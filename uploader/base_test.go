package uploader

import (
	"context"
	"errors"
	"io"
	"io/fs"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
)

// insertRecord captures one INSERT request as the fake received it. The body
// is kept raw (the fake never decodes it, so cached-format bodies cannot
// break it).
type insertRecord struct {
	query string
	token string
	body  []byte
}

// fakeClickHouse counts INSERT requests and /ping requests, records every
// INSERT, and fails with 500 until "up" is set.
type fakeClickHouse struct {
	up      atomic.Bool
	inserts atomic.Int64
	pings   atomic.Int64

	mu      sync.Mutex
	records []insertRecord
}

func (f *fakeClickHouse) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/ping" {
		f.pings.Add(1)
		if f.up.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
		return
	}

	body, _ := io.ReadAll(r.Body)

	f.mu.Lock()
	f.records = append(f.records, insertRecord{
		query: r.URL.Query().Get("query"),
		token: r.URL.Query().Get("insert_deduplication_token"),
		body:  body,
	})
	f.mu.Unlock()

	f.inserts.Add(1)
	if !f.up.Load() {
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = io.WriteString(w, "download is overloaded")
		return
	}
	w.WriteHeader(http.StatusOK)
	_, _ = io.WriteString(w, "\nOk.\n")
}

// snapshot returns a copy of all INSERT records received so far.
func (f *fakeClickHouse) snapshot() []insertRecord {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]insertRecord(nil), f.records...)
}

// countRowBinaryRows counts the point records in a RowBinary body by reading
// it back with helper/RowBinary (mirrors how writeSpoolFile/writeFile produce
// point files). Only points-uploader bodies are in this format; tests of the
// other uploader types assert via existsCache instead.
func countRowBinaryRows(t *testing.T, body []byte) int {
	t.Helper()
	require := require.New(t)

	path := filepath.Join(t.TempDir(), "body.bin")
	require.NoError(os.WriteFile(path, body, 0644))

	reader, err := RowBinary.NewReader(path, false)
	require.NoError(err)
	defer reader.Close()

	n := 0
	for {
		if _, err := reader.ReadRecord(); err != nil {
			break
		}
		n++
	}
	return n
}

func testPoint() point {
	now := uint32(1700000000)
	return point{
		path:    "test.metric.one",
		value:   1.0,
		time:    now,
		date:    RowBinary.TimestampToDays(now),
		version: now,
	}
}

// writeSpoolFile creates the given spool file with one valid point in it.
func writeSpoolFile(t *testing.T, path string) {
	t.Helper()

	tmp, err := writeFile([]point{testPoint()}, config.CompAlgoNone, 0)
	require.NoError(t, err)
	defer os.Remove(tmp)

	src, err := os.Open(tmp)
	require.NoError(t, err)
	defer src.Close()

	dst, err := os.OpenFile(path, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0644)
	require.NoError(t, err)
	defer dst.Close()

	_, err = io.Copy(dst, src)
	require.NoError(t, err)
}

// newTestBase creates a Base for tests with the same batching defaults
// Config.Parse applies in production. opts adjust the config afterwards
// (e.g. to disable batching or the dedup token); existing 2-arg calls keep
// the defaults.
func newTestBase(t *testing.T, url string, opts ...func(*Config)) (*Base, string) {
	t.Helper()

	root := t.TempDir()
	uploadDir := filepath.Join(root, "graphite")
	require.NoError(t, os.Mkdir(uploadDir, 0755))

	tokenEnabled := true
	base := &Base{
		path:    uploadDir,
		name:    "graphite",
		queue:   make(chan string, 1024),
		inQueue: make(map[string]bool),
		logger:  zap.NewNop(),
		config: &Config{
			TableName: "graphite.points",
			URL:       url,
			client:    &http.Client{Timeout: 5 * time.Second},
			Threads:   1,
			// same defaults as Config.Parse applies in production
			MaxFilesPerInsert:        100,
			MaxBytesPerInsert:        config.Size(256 << 20),
			InsertDeduplicationToken: &tokenEnabled,
		},
		backoff: newBackoff(50*time.Millisecond, 200*time.Millisecond),
	}
	base.backoff.noJitter = true

	for _, opt := range opts {
		opt(base.config)
	}

	return base, uploadDir
}

func TestPingURL(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	for _, tt := range []struct {
		raw  string
		want string
	}{
		{"http://h:8123/?user=u&password=p", "http://h:8123/ping"},
		{"http://proxy/ch/?x=1", "http://proxy/ch/ping"},
		{"https://u:p@h/", "https://h/ping"},
		{"http://127.0.0.1:8123", "http://127.0.0.1:8123/ping"},
		{"http://h:8123/a/b/?query=INSERT", "http://h:8123/a/b/ping"},
	} {
		got, err := pingURL(tt.raw)
		require.NoError(err, tt.raw)
		assert.Equal(tt.want, got, tt.raw)
	}

	_, err := pingURL("://bad url")
	assert.Error(err)
	_, err = pingURL("garbage")
	assert.Error(err)
}

func TestUploadRetriesWithBackoffAndPing(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	fake := &fakeClickHouse{}
	srv := httptest.NewServer(fake)
	defer srv.Close()

	base, uploadDir := newTestBase(t, srv.URL)

	// spool file with a broken-free symlink, as the writer would create it
	full := filepath.Join(uploadDir, "default.100")
	writeSpoolFile(t, filepath.Join(uploadDir, "..", "default.100.master"))
	require.NoError(os.Symlink(filepath.Join(uploadDir, "..", "default.100.master"), full))

	var finished atomic.Int64
	seen := make(chan string, 1)

	base.onFinished = func(name string) {
		finished.Add(1)
		seen <- name
	}

	_ = NewPoints(base, false) // installs the points handler into base
	require.NoError(base.Start())
	defer base.Stop()

	// wait until the file was picked up
	require.Eventually(func() bool { return fake.inserts.Load() >= 1 }, 5*time.Second, 10*time.Millisecond,
		"first INSERT attempt must happen")

	// while ClickHouse is down, retries must stop at the failing ping: only the
	// first attempt parses the file.
	time.Sleep(time.Second)
	assert.LessOrEqual(fake.inserts.Load(), int64(2), "only the first attempt may parse while failing")
	assert.GreaterOrEqual(fake.pings.Load(), int64(2), "must probe /ping while failing")

	// flip the server up: within 1s the file must be finished
	fake.up.Store(true)

	require.Eventually(func() bool { return finished.Load() == 1 }, time.Second, 10*time.Millisecond,
		"upload must finish after ClickHouse recovers")
	assert.Equal("default.100", <-seen)
	assert.LessOrEqual(fake.inserts.Load(), int64(3))

	// the link was renamed to its "_"-prefixed marker
	_, err := os.Lstat(full)
	assert.True(os.IsNotExist(err), "link must be renamed to finished marker: %v", err)
	_, err = os.Lstat(filepath.Join(uploadDir, "_default.100"))
	assert.NoError(err, "finished marker must exist")

	base.Lock()
	defer base.Unlock()
	assert.False(base.backoff.Failing())
	base.backoff.mu.Lock()
	assert.Equal(time.Duration(0), base.backoff.delay)
	base.backoff.mu.Unlock()
}

func TestEnqueueDedup(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	var calls atomic.Int64
	release := make(chan struct{})

	base, _ := newTestBase(t, "http://unused.invalid")
	base.handler = func(ctx context.Context, logger *zap.Logger, filenames []string) ([]string, uint64, error) {
		calls.Add(1)
		<-release
		return filenames, 1, nil
	}
	base.onFinished = func(name string) {}

	base.Enqueue("default.1")
	base.Enqueue("default.1")
	assert.Len(base.queue, 1, "same base name enqueued twice must be deduplicated")
	assert.Contains(base.inQueue, filepath.Join(base.path, "default.1"))

	require.NoError(base.Start())
	defer base.Stop()

	close(release)

	require.Eventually(func() bool { return calls.Load() == 1 }, 5*time.Second, 10*time.Millisecond,
		"handler must be called exactly once")

	// after processing, the same name can be enqueued again
	require.Eventually(func() bool {
		base.Lock()
		defer base.Unlock()
		return len(base.inQueue) == 0
	}, 5*time.Second, 10*time.Millisecond)

	base.Enqueue("default.1")
	require.Eventually(func() bool { return calls.Load() == 2 }, 5*time.Second, 10*time.Millisecond,
		"after RemoveFromQueue the name may be re-enqueued")
}

func TestVanishedFileDropped(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	fake := &fakeClickHouse{}
	srv := httptest.NewServer(fake)
	defer srv.Close()

	base, uploadDir := newTestBase(t, srv.URL)

	// spool file whose symlink target vanishes (writer's master removed on cleanup)
	master := filepath.Join(uploadDir, "..", "default.200")
	writeSpoolFile(t, master)
	link := filepath.Join(uploadDir, "default.200")
	require.NoError(os.Symlink(master, link))
	require.NoError(os.Remove(master))

	// the parse error for a vanished file must be ErrNotExist
	_, err := RowBinary.NewReader(link, false)
	assert.True(errors.Is(err, fs.ErrNotExist))

	base.onFinished = func(name string) {
		t.Error("onFinished must not be called for a vanished file")
	}

	_ = NewPoints(base, false)
	require.NoError(base.Start())
	defer base.Stop()

	// the worker must drain the queue (drop the file) without backoff bookkeeping
	require.Eventually(func() bool {
		base.Lock()
		defer base.Unlock()
		return len(base.inQueue) == 0
	}, 5*time.Second, 10*time.Millisecond, "vanished file must be dropped from the queue")

	assert.False(base.backoff.Failing(), "vanished file must not trigger backoff Failure")
	assert.Zero(base.backoff.currentDelay())

	_, err = os.Lstat(filepath.Join(uploadDir, "_default.200"))
	assert.True(os.IsNotExist(err), "vanished file must not be marked finished")
}
