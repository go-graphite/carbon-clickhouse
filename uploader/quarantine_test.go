package uploader

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// attemptsCap mirrors maxAttempts: how many consecutive failed attempts of one
// spool file are tolerated before it is quarantined.
const attemptsCap = 3

// quarantineName is the subdirectory of the spool root unparseable chunks are
// moved to.
const quarantineName = "quarantine"

// logCapture collects the uploader log so a test can assert on it. The upload
// threads write concurrently, so it is guarded.
type logCapture struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (c *logCapture) Write(p []byte) (int, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.Write(p)
}

func (c *logCapture) String() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.buf.String()
}

// capturingLogger returns a logger that writes every entry as JSON to a
// buffer the test can inspect.
func capturingLogger() (*zap.Logger, *logCapture) {
	c := &logCapture{}
	encCfg := zap.NewProductionEncoderConfig()
	core := zapcore.NewCore(
		zapcore.NewJSONEncoder(encCfg),
		zapcore.AddSync(c),
		zap.DebugLevel,
	)
	return zap.New(core), c
}

// fakeClickHouse answers /ping and counts INSERT requests. With up false every
// INSERT fails with a 500 after its body was read, as an overloaded ClickHouse
// does; failInserts makes the next n INSERTs fail the same way while the server
// is up, which is the transient-failure seam.
type fakeClickHouse struct {
	up          atomic.Bool
	inserts     atomic.Int64
	failInserts atomic.Int64

	mu      sync.Mutex
	records int
}

// failInsert reports whether this INSERT attempt must fail and counts it down.
func (f *fakeClickHouse) failInsert() bool {
	if f.failInserts.Load() <= 0 {
		return false
	}
	f.failInserts.Add(-1)
	return true
}

func (f *fakeClickHouse) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/ping" {
		w.WriteHeader(http.StatusOK)
		return
	}

	_, _ = io.Copy(io.Discard, r.Body)
	f.inserts.Add(1)

	f.mu.Lock()
	f.records++
	f.mu.Unlock()

	if !f.up.Load() || f.failInsert() {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "download is overloaded")
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "\nOk.\n")
}

// earlyRejectClickHouse answers /ping with 200 but rejects the first n INSERTs
// WITHOUT reading the request body, the way a real server does when it refuses
// a request up front (auth failure, missing table or INSERT grant, quota
// exceeded, a proxy error): the transport aborts and closes the request body
// while the uploader is still streaming the spool into it. That pipe close must
// not be counted as a parse failure of the file being streamed, or a healthy
// large chunk is quarantined by an operational incident.
type earlyRejectClickHouse struct {
	rejects atomic.Int64 // countdown of INSERTs to reject up front
	inserts atomic.Int64
}

func (f *earlyRejectClickHouse) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/ping" {
		w.WriteHeader(http.StatusOK)
		return
	}

	f.inserts.Add(1)
	if f.rejects.Add(-1) >= 0 {
		w.Header().Set("X-ClickHouse-Exception-Code", "516")
		w.WriteHeader(http.StatusInternalServerError)
		return // the body is never read
	}
	_, _ = io.Copy(io.Discard, r.Body)
	w.WriteHeader(http.StatusOK)
}

// handlerCounter counts how often the upload handler was called per spool file
// name, which is the number of parse attempts the worker made.
type handlerCounter struct {
	mu     sync.Mutex
	counts map[string]int
}

func newHandlerCounter() *handlerCounter {
	return &handlerCounter{counts: make(map[string]int)}
}

func (c *handlerCounter) wrap(inner func(context.Context, *zap.Logger, string) (uint64, error)) func(context.Context, *zap.Logger, string) (uint64, error) {
	return func(ctx context.Context, logger *zap.Logger, filename string) (uint64, error) {
		c.mu.Lock()
		c.counts[filepath.Base(filename)]++
		c.mu.Unlock()
		return inner(ctx, logger, filename)
	}
}

func (c *handlerCounter) get(name string) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.counts[name]
}

// newQuarantineTestBase creates a Base for the upload directory of a fresh
// spool root. opts adjust the config afterwards.
func newQuarantineTestBase(t *testing.T, url string, opts ...func(*Config)) (*Base, string) {
	t.Helper()

	root := t.TempDir()
	uploadDir := filepath.Join(root, "graphite")
	require.NoError(t, os.Mkdir(uploadDir, 0755))

	base := &Base{
		path:    uploadDir,
		name:    "graphite",
		queue:   make(chan string, 1024),
		inQueue: make(map[string]bool),
		logger:  zap.NewNop(),
		config: &Config{
			TableName: "graphite.points",
			URL:       url,
			client:    &http.Client{Timeout: 20 * time.Second},
			Threads:   1,
		},
	}

	for _, opt := range opts {
		opt(base.config)
	}

	return base, uploadDir
}

// writeSpoolPoints creates a spool master file for spoolName next to the
// upload directory (as the writer does) carrying the given points, plus the
// symlink inside the upload directory. Returns the link path.
func writeSpoolPoints(t *testing.T, uploadDir, spoolName string, points []point) string {
	t.Helper()
	require := require.New(t)

	tmp, err := writeFile(points, config.CompAlgoNone, 0)
	require.NoError(err)
	defer os.Remove(tmp)

	master := filepath.Join(uploadDir, "..", spoolName)

	src, err := os.Open(tmp)
	require.NoError(err)
	defer src.Close()

	dst, err := os.OpenFile(master, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	require.NoError(err)
	defer dst.Close()

	_, err = io.Copy(dst, src)
	require.NoError(err)

	link := filepath.Join(uploadDir, spoolName)
	require.NoError(os.Symlink(master, link))
	return link
}

// writeCorruptSpoolPoints creates a spool master carrying two points and cuts
// the last 5 bytes off it, as a chunk whose finalization failed (e.g. ENOSPC on
// the last flush) ends up on disk: its last record is incomplete, so every
// parse attempt fails with a truncation error.
func writeCorruptSpoolPoints(t *testing.T, uploadDir, spoolName string) {
	t.Helper()
	require := require.New(t)

	link := writeSpoolPoints(t, uploadDir, spoolName, []point{testPoint(), testPoint()})

	target, err := os.Readlink(link)
	require.NoError(err)
	master := target
	if !filepath.IsAbs(master) {
		master = filepath.Join(filepath.Dir(link), master)
	}

	fi, err := os.Stat(master)
	require.NoError(err)
	require.Greater(fi.Size(), int64(5))
	require.NoError(os.Truncate(master, fi.Size()-5))
}

func testPoint() point {
	now := uint32(1700000000)
	return point{
		path:    "test.metric.one",
		value:   1.0,
		time:    now,
		date:    18049,
		version: now,
	}
}

// markerExists reports whether the finished marker of name exists in the
// upload directory.
func markerExists(t *testing.T, uploadDir, name string) bool {
	t.Helper()
	_, err := os.Lstat(filepath.Join(uploadDir, "_"+name))
	return err == nil
}

// quarantinePath is where a chunk quarantined from uploadDir is expected.
func quarantinePath(uploadDir, name string) string {
	return filepath.Join(filepath.Dir(uploadDir), quarantineName, name)
}

// attemptsSnapshot returns a copy of the per-file attempt counters.
func attemptsSnapshot(u *Base) map[string]int {
	u.Lock()
	defer u.Unlock()
	return make(map[string]int, len(u.attempts))
}

// TestUnparseableChunkQuarantinedAfterBoundedAttempts pins the terminal state
// for a chunk that can never be parsed: after a bounded number of attempts it
// leaves the spool (into <spool>/quarantine) with a loud error and the counter
// goes up, while a healthy chunk of the same spool keeps being uploaded.
func TestUnparseableChunkQuarantinedAfterBoundedAttempts(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	fake := &fakeClickHouse{}
	fake.up.Store(true)
	srv := httptest.NewServer(fake)
	defer srv.Close()

	base, uploadDir := newQuarantineTestBase(t, srv.URL)
	logger, logs := capturingLogger()
	base.logger = logger

	writeCorruptSpoolPoints(t, uploadDir, "default.101")
	writeSpoolPoints(t, uploadDir, "default.100", []point{testPoint()})

	_ = NewPoints(base, false)
	counter := newHandlerCounter()
	base.handler = counter.wrap(base.handler)

	require.NoError(base.Start())
	defer base.Stop()

	require.Eventually(func() bool { return markerExists(t, uploadDir, "default.100") },
		10*time.Second, 10*time.Millisecond, "the healthy chunk must be uploaded")

	// the unparseable chunk is moved out of the spool root, where no scanner
	// (writer link/cleanup, uploader rescan) picks it up again
	require.Eventually(func() bool {
		_, err := os.Stat(quarantinePath(uploadDir, "default.101"))
		return err == nil
	}, 15*time.Second, 10*time.Millisecond, "the unparseable chunk must be moved to the quarantine directory")

	_, err := os.Stat(filepath.Join(filepath.Dir(uploadDir), "default.101"))
	assert.True(os.IsNotExist(err), "the quarantined chunk must be out of the spool root: %v", err)
	_, err = os.Lstat(filepath.Join(uploadDir, "default.101"))
	assert.True(os.IsNotExist(err), "the quarantined chunk's link must be gone: %v", err)
	assert.False(markerExists(t, uploadDir, "default.101"), "a quarantined chunk must not be marked finished")

	// exactly the bounded number of attempts, and no later retry
	assert.Equal(attemptsCap, counter.get("default.101"), "the chunk must be attempted %d times, never more", attemptsCap)
	time.Sleep(300 * time.Millisecond)
	assert.Equal(attemptsCap, counter.get("default.101"), "a quarantined chunk must not be retried")
	assert.Empty(attemptsSnapshot(base), "the attempt history of a quarantined chunk must be dropped")

	// a loud, operator-facing error names the chunk and where it went
	text := logs.String()
	assert.Contains(text, `"level":"error"`)
	assert.Contains(text, "quarantin")
	assert.Contains(text, "default.101")

	stats := map[string]float64{}
	base.Stat(func(metric string, value float64) { stats[metric] = value })
	assert.Equal(float64(1), stats["quarantined"], "the quarantine must be counted")
}

// TestQuarantineBlamesTheFailingFile pins the attribution: with a healthy chunk
// serving as neighbour, the quarantine hits exactly the corrupt chunk - blaming
// the wrong file would quarantine a healthy chunk and keep the broken one in
// the spool.
func TestQuarantineBlamesTheFailingFile(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	fake := &fakeClickHouse{}
	fake.up.Store(true)
	srv := httptest.NewServer(fake)
	defer srv.Close()

	base, uploadDir := newQuarantineTestBase(t, srv.URL)

	writeSpoolPoints(t, uploadDir, "default.100", []point{testPoint()})
	writeCorruptSpoolPoints(t, uploadDir, "default.101")
	writeSpoolPoints(t, uploadDir, "default.102", []point{testPoint()})

	_ = NewPoints(base, false)
	counter := newHandlerCounter()
	base.handler = counter.wrap(base.handler)

	require.NoError(base.Start())
	defer base.Stop()

	require.Eventually(func() bool {
		return markerExists(t, uploadDir, "default.100") && markerExists(t, uploadDir, "default.102")
	}, 10*time.Second, 10*time.Millisecond, "both healthy chunks must be uploaded")

	require.Eventually(func() bool {
		_, err := os.Stat(quarantinePath(uploadDir, "default.101"))
		return err == nil
	}, 15*time.Second, 10*time.Millisecond, "the corrupt chunk must be quarantined")

	entries, err := os.ReadDir(filepath.Join(filepath.Dir(uploadDir), quarantineName))
	require.NoError(err)
	names := make([]string, 0, len(entries))
	for _, e := range entries {
		names = append(names, e.Name())
	}
	assert.Equal([]string{"default.101"}, names,
		"the quarantine must contain exactly the chunk that failed to parse")

	assert.Equal(1, counter.get("default.100"), "a healthy chunk must be attempted once")
	assert.Equal(1, counter.get("default.102"), "a healthy chunk must be attempted once")
	assert.Equal(attemptsCap, counter.get("default.101"))
	assert.False(markerExists(t, uploadDir, "default.101"))
}

// TestTransientUploadFailureDoesNotQuarantine pins the other side of the
// distinction: uploads that fail in transport (ClickHouse answering 500, not
// the chunk failing to parse) keep retrying and are never quarantined.
func TestTransientUploadFailureDoesNotQuarantine(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	fake := &fakeClickHouse{}
	fake.up.Store(true)
	fake.failInserts.Store(2) // two failed attempts, then success
	srv := httptest.NewServer(fake)
	defer srv.Close()

	base, uploadDir := newQuarantineTestBase(t, srv.URL)

	writeSpoolPoints(t, uploadDir, "default.100", []point{testPoint()})

	_ = NewPoints(base, false)
	counter := newHandlerCounter()
	base.handler = counter.wrap(base.handler)

	require.NoError(base.Start())
	defer base.Stop()

	require.Eventually(func() bool { return markerExists(t, uploadDir, "default.100") },
		20*time.Second, 10*time.Millisecond, "a chunk whose INSERT failed transiently must be uploaded on a later attempt")

	assert.Equal(3, counter.get("default.100"), "two failed attempts then one success")
	_, err := os.Stat(filepath.Join(filepath.Dir(uploadDir), quarantineName))
	assert.True(os.IsNotExist(err), "a transient failure must never be quarantined: %v", err)
	assert.Empty(attemptsSnapshot(base), "an upload-side failure belongs to no file: no strike may be recorded")
}

// TestPermanentOutageDoesNotQuarantine is the bounded-transient case: an upload
// destination that keeps failing every attempt makes the uploader retry, well
// past the attempt cap, without quarantining anything - a chunk that parses
// fine must not be punished for a broken ClickHouse.
func TestPermanentOutageDoesNotQuarantine(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	fake := &fakeClickHouse{}
	fake.failInserts.Store(100000) // every INSERT fails, /ping is fine
	srv := httptest.NewServer(fake)
	defer srv.Close()

	base, uploadDir := newQuarantineTestBase(t, srv.URL)

	writeSpoolPoints(t, uploadDir, "default.100", []point{testPoint()})

	_ = NewPoints(base, false)

	require.NoError(base.Start())
	defer base.Stop()

	require.Eventually(func() bool { return fake.inserts.Load() > int64(attemptsCap) },
		30*time.Second, 10*time.Millisecond, "a failing INSERT must be retried past the attempt cap")

	assert.False(markerExists(t, uploadDir, "default.100"), "nothing may be marked finished while the INSERTs fail")
	_, err := os.Stat(filepath.Join(filepath.Dir(uploadDir), quarantineName))
	assert.True(os.IsNotExist(err), "a permanent outage must never quarantine a parseable chunk: %v", err)
	_, err = os.Lstat(filepath.Join(uploadDir, "default.100"))
	assert.NoError(err, "the chunk must stay in the spool for the retry")
	assert.Empty(attemptsSnapshot(base), "an upload-side failure belongs to no file: no strike may be recorded")
}

// largePoints returns n distinct-path points, ~5 MB on disk: the parse loop is
// still writing when an up-front rejected INSERT closes the pipe, so the test
// provably crosses the transport abort mid-file. A small chunk would finish
// parsing into the pipe buffering before the rejection arrives and hide the
// bug.
func largePoints(n int) []point {
	points := make([]point, n)
	for i := range points {
		points[i] = testPoint()
		points[i].path = fmt.Sprintf("test.metric.%d", i)
	}
	return points
}

// TestEarlyRejectedInsertDoesNotQuarantine pins the transient classification of
// the points uploader: an INSERT rejected before its body is consumed - auth
// failure, missing table or grant, quota, proxy error, all states /ping cannot
// distinguish - fails the upload as TRANSIENT and the chunk uploads once the
// destination accepts again.
func TestEarlyRejectedInsertDoesNotQuarantine(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	fake := &earlyRejectClickHouse{}
	fake.rejects.Store(4) // four up-front rejections, then accept
	srv := httptest.NewServer(fake)
	defer srv.Close()

	base, uploadDir := newQuarantineTestBase(t, srv.URL)

	writeSpoolPoints(t, uploadDir, "default.100", largePoints(150000))

	_ = NewPoints(base, false)

	require.NoError(base.Start())
	defer base.Stop()

	require.Eventually(func() bool { return markerExists(t, uploadDir, "default.100") },
		30*time.Second, 10*time.Millisecond, "the chunk must upload once the destination accepts again")
	assert.GreaterOrEqual(fake.inserts.Load(), int64(5), "four rejections then the accepted retry")

	_, err := os.Stat(filepath.Join(filepath.Dir(uploadDir), quarantineName))
	assert.True(os.IsNotExist(err), "an INSERT rejected up front must never quarantine the chunk: %v", err)
}

// TestEarlyRejectedInsertNeverCountsAttempts pins the same invariant without the
// accepting retry: while every INSERT is rejected up front, the attempt map must
// stay EMPTY - no strike may ever be recorded for an upload-side failure.
// Without a success there is no reset to mask a misattributed strike, so this is
// the assertion that catches a marker-only classification on a single rejection.
func TestEarlyRejectedInsertNeverCountsAttempts(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	fake := &earlyRejectClickHouse{}
	fake.rejects.Store(1 << 30) // reject everything
	srv := httptest.NewServer(fake)
	defer srv.Close()

	base, uploadDir := newQuarantineTestBase(t, srv.URL)

	writeSpoolPoints(t, uploadDir, "default.100", largePoints(150000))

	_ = NewPoints(base, false)

	require.NoError(base.Start())
	defer base.Stop()

	// well past the quarantine cap: any counted strike would have moved the
	// chunk by now
	require.Eventually(func() bool { return fake.inserts.Load() > int64(attemptsCap)+2 },
		30*time.Second, 10*time.Millisecond, "the rejected INSERT must keep being retried")

	_, err := os.Stat(filepath.Join(filepath.Dir(uploadDir), quarantineName))
	assert.True(os.IsNotExist(err), "a permanent up-front rejection must never quarantine a parseable chunk: %v", err)
	_, err = os.Lstat(filepath.Join(uploadDir, "default.100"))
	assert.NoError(err, "the chunk must stay in the spool for the retry")
	assert.Empty(attemptsSnapshot(base),
		"an upload-side failure belongs to no file: not one strike may be recorded, and no success has reset the map here")
}

// TestCachedEarlyRejectedInsertDoesNotQuarantine is the cached-uploader variant:
// the series uploader streams the spool through the same pipe, so its parse loop
// must classify the transport's pipe close as upload-side too.
func TestCachedEarlyRejectedInsertDoesNotQuarantine(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	fake := &earlyRejectClickHouse{}
	fake.rejects.Store(4) // four up-front rejections, then accept
	srv := httptest.NewServer(fake)
	defer srv.Close()

	base, uploadDir := newQuarantineTestBase(t, srv.URL, func(c *Config) { c.TableName = "graphite.series" })
	_ = NewSeries(base, false)

	// DISTINCT paths: the series uploader emits one row per series, so a chunk
	// of one repeated series would produce a single small write that completes
	// before the rejection arrives and never crosses the abort
	writeSpoolPoints(t, uploadDir, "default.100", largePoints(150000))

	require.NoError(base.Start())
	defer base.Stop()

	require.Eventually(func() bool { return markerExists(t, uploadDir, "default.100") },
		30*time.Second, 10*time.Millisecond, "the chunk must upload once the destination accepts again")
	assert.GreaterOrEqual(fake.inserts.Load(), int64(5), "four rejections then the accepted retry")

	_, err := os.Stat(filepath.Join(filepath.Dir(uploadDir), quarantineName))
	assert.True(os.IsNotExist(err), "an INSERT rejected up front must never quarantine the cached uploader's chunk: %v", err)
}

// TestAttemptCountingIsPerFile pins the accounting the transient/terminal split
// rests on: the failure counter is per file, not shared. A shared (or global)
// counter would quarantine the second failing file of an incident after the
// first one used up the budget.
func TestAttemptCountingIsPerFile(t *testing.T) {
	assert := assert.New(t)

	u := &Base{}
	assert.Equal(1, u.failAttempt("a"))
	assert.Equal(2, u.failAttempt("a"))
	// a different file starts from zero
	assert.Equal(1, u.failAttempt("b"))
	// one file's success does not clear another file's history
	u.clearAttempts("a")
	assert.Equal(2, u.failAttempt("b"))
	// and the cap is reachable per file, never sooner
	assert.Equal(attemptsCap, u.failAttempt("b"))
}
