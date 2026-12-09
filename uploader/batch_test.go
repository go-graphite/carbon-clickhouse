package uploader

import (
	"bytes"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/config"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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

// finishedRecorder collects the names passed to onFinished.
type finishedRecorder struct {
	mu    sync.Mutex
	names []string
}

func (r *finishedRecorder) add(name string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.names = append(r.names, name)
}

func (r *finishedRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.names...)
}

func markerExists(t *testing.T, uploadDir, name string) bool {
	t.Helper()
	_, err := os.Lstat(filepath.Join(uploadDir, "_"+name))
	return err == nil
}

func TestBatchCombinesQueuedFiles(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	fake := &fakeClickHouse{}
	fake.up.Store(true)
	srv := httptest.NewServer(fake)
	defer srv.Close()

	base, uploadDir := newTestBase(t, srv.URL)

	names := []string{"default.100", "default.101", "default.102"}
	for _, name := range names {
		writeSpoolPoints(t, uploadDir, name, []point{testPoint()})
	}

	var finished finishedRecorder
	base.onFinished = finished.add

	_ = NewPoints(base, false)

	for _, name := range names {
		base.Enqueue(name)
	}
	require.NoError(base.Start())
	defer base.Stop()

	// wait for the whole batch to be uploaded before counting INSERTs
	require.Eventually(func() bool { return len(finished.snapshot()) == 3 }, 5*time.Second, 10*time.Millisecond,
		"all three files must be finished")

	assert.ElementsMatch(names, finished.snapshot(), "onFinished must be called once per file")

	recs := fake.snapshot()
	require.Len(recs, 1, "the queued files must go into exactly one INSERT")
	assert.Contains(recs[0].query, "INSERT INTO graphite.points")
	assert.Equal(3, countRowBinaryRows(t, recs[0].body), "the one INSERT must carry all three points")
	assert.NotEmpty(recs[0].token, "the INSERT must carry the dedup token by default")

	for _, name := range names {
		assert.True(markerExists(t, uploadDir, name), "finished marker %s must exist", "_"+name)
	}

	base.Lock()
	assert.Empty(base.inQueue, "the queue bookkeeping must be drained")
	base.Unlock()
}

func TestBatchRespectsLimits(t *testing.T) {
	require := require.New(t)
	assert := assert.New(t)

	t.Run("max files per insert", func(t *testing.T) {
		fake := &fakeClickHouse{}
		fake.up.Store(true)
		srv := httptest.NewServer(fake)
		defer srv.Close()

		base, uploadDir := newTestBase(t, srv.URL, func(c *Config) { c.MaxFilesPerInsert = 2 })

		names := []string{"default.100", "default.101", "default.102", "default.103"}
		for _, name := range names {
			writeSpoolPoints(t, uploadDir, name, []point{testPoint()})
			base.Enqueue(name)
		}

		_ = NewPoints(base, false)
		require.NoError(base.Start())
		defer base.Stop()

		// 4 files, at most 2 per INSERT -> exactly 2 INSERTs of 2 rows
		require.Eventually(func() bool {
			recs := fake.snapshot()
			if len(recs) != 2 {
				return false
			}
			for _, rec := range recs {
				if countRowBinaryRows(t, rec.body) != 2 {
					return false
				}
			}
			return true
		}, 5*time.Second, 10*time.Millisecond, "the 4 files must go into 2 INSERTs of 2 rows")

		// once both INSERTs were received, all 4 files are accounted for and
		// the queue is empty: no further INSERT is possible
		assert.Len(fake.snapshot(), 2, "no further INSERT once the batch limit splits the files")

		require.Eventually(func() bool {
			for _, name := range names {
				if !markerExists(t, uploadDir, name) {
					return false
				}
			}
			return true
		}, 5*time.Second, 10*time.Millisecond, "all files must be marked finished")
	})

	t.Run("max bytes per insert", func(t *testing.T) {
		fake := &fakeClickHouse{}
		fake.up.Store(true)
		srv := httptest.NewServer(fake)
		defer srv.Close()

		base, uploadDir := newTestBase(t, srv.URL)

		names := []string{"default.100", "default.101", "default.102"}
		for _, name := range names {
			writeSpoolPoints(t, uploadDir, name, []point{testPoint()})
		}

		// budget = the size of ONE spool file: only the first file of a batch
		// ever fits it (the first file is always included)
		st, err := os.Stat(filepath.Join(uploadDir, names[0]))
		require.NoError(err)
		base.config.MaxBytesPerInsert = config.Size(st.Size())

		for _, name := range names {
			base.Enqueue(name)
		}

		_ = NewPoints(base, false)
		require.NoError(base.Start())
		defer base.Stop()

		require.Eventually(func() bool {
			recs := fake.snapshot()
			if len(recs) != 3 {
				return false
			}
			for _, rec := range recs {
				if countRowBinaryRows(t, rec.body) != 1 {
					return false
				}
			}
			return true
		}, 5*time.Second, 10*time.Millisecond, "only one file per batch fits the byte budget")

		assert.Len(fake.snapshot(), 3, "no further INSERT once the budget splits the files")
	})
}

func TestBatchRetryStableToken(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	fake := &fakeClickHouse{} // starts down
	srv := httptest.NewServer(fake)
	defer srv.Close()

	base, uploadDir := newTestBase(t, srv.URL)

	writeSpoolPoints(t, uploadDir, "default.10", []point{testPoint()})
	writeSpoolPoints(t, uploadDir, "default.11", []point{testPoint()})

	base.Enqueue("default.10")
	base.Enqueue("default.11")

	_ = NewPoints(base, false)
	require.NoError(base.Start())
	defer base.Stop()

	// wait for the first, doomed attempt of the batch
	require.Eventually(func() bool { return len(fake.snapshot()) >= 1 }, 5*time.Second, 10*time.Millisecond,
		"the batch must be attempted while the server is down")

	// a file that arrives during the failing backoff must NOT be smuggled
	// into the retry of the frozen batch
	writeSpoolPoints(t, uploadDir, "default.12", []point{testPoint()})
	base.Enqueue("default.12")

	// the retry loop is gated by the backoff + failing ping: 400 ms covers
	// more than two backoff periods (50 ms, 100 ms, 200 ms) at the test's
	// config, so no further INSERT may happen while the server is down
	time.Sleep(400 * time.Millisecond)
	assert.Len(fake.snapshot(), 1, "the ping gate must prevent further INSERTs while failing")

	fake.up.Store(true)

	// the frozen batch [default.10, default.11] is retried with the same token
	require.Eventually(func() bool { return len(fake.snapshot()) >= 2 }, 2*time.Second, 10*time.Millisecond,
		"the batch must be retried after the server recovers")

	recs := fake.snapshot()
	assert.NotEmpty(recs[0].token)
	assert.Equal(recs[0].token, recs[1].token, "the retry must carry the same dedup token")
	assert.Equal(2, countRowBinaryRows(t, recs[1].body), "the retry must resend exactly the frozen file set")

	// afterwards default.12 is uploaded as its own batch with a different token
	require.Eventually(func() bool { return markerExists(t, uploadDir, "default.12") }, 2*time.Second, 10*time.Millisecond,
		"default.12 must be uploaded as a later batch")

	recs = fake.snapshot()
	require.Len(recs, 3, "no further INSERT once all files are done")
	assert.NotEqual(recs[0].token, recs[2].token, "a different file set must have a different token")
	assert.Equal(1, countRowBinaryRows(t, recs[2].body))

	for _, name := range []string{"default.10", "default.11", "default.12"} {
		assert.True(markerExists(t, uploadDir, name), "finished marker %s must exist", "_"+name)
	}
}

func TestBatchDropsVanishedFile(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	fake := &fakeClickHouse{}
	fake.up.Store(true)
	srv := httptest.NewServer(fake)
	defer srv.Close()

	base, uploadDir := newTestBase(t, srv.URL)

	writeSpoolPoints(t, uploadDir, "default.10", []point{testPoint()})
	writeSpoolPoints(t, uploadDir, "default.11", []point{testPoint()})
	writeSpoolPoints(t, uploadDir, "default.12", []point{testPoint()})

	// default.11's master vanishes before the batch is processed
	require.NoError(os.Remove(filepath.Join(uploadDir, "..", "default.11")))

	var finished finishedRecorder
	base.onFinished = finished.add

	_ = NewPoints(base, false)

	base.Enqueue("default.10")
	base.Enqueue("default.11")
	base.Enqueue("default.12")
	require.NoError(base.Start())
	defer base.Stop()

	// the two survivors are finished; onFinished must be called exactly twice
	require.Eventually(func() bool { return len(finished.snapshot()) == 2 }, 5*time.Second, 10*time.Millisecond,
		"the two surviving files must be finished exactly once")

	assert.ElementsMatch([]string{"default.10", "default.12"}, finished.snapshot(),
		"onFinished must not be called for the vanished file")

	recs := fake.snapshot()
	require.Len(recs, 1, "the survivors must go into a single INSERT")
	assert.Equal(2, countRowBinaryRows(t, recs[0].body), "the vanished file must not fail the others")

	assert.True(markerExists(t, uploadDir, "default.10"))
	assert.True(markerExists(t, uploadDir, "default.12"))
	_, err := os.Lstat(filepath.Join(uploadDir, "_default.11"))
	assert.True(os.IsNotExist(err), "the vanished file must not be marked finished")

	assert.False(base.backoff.Failing(), "a vanished file in a batch must not trigger backoff")
	assert.Zero(base.backoff.currentDelay())
}

func TestCachedBatchCommitOnlyAfterSuccess(t *testing.T) {
	for _, tt := range []struct {
		name         string
		table        string
		wantNameHits int // times the full series name occurs in one file's INSERT body
		setup        func(*Base) *cached
	}{
		{"tree", "graphite.tree", 1, func(b *Base) *cached { return NewTree(b).cached }},
		{"series", "graphite.series", 1, func(b *Base) *cached { return NewSeries(b, false).cached }},
		// the index uploader writes the full series name in both the
		// tree-index row and the daily-index row
		{"index", "graphite.index", 2, func(b *Base) *cached { return NewIndex(b).cached }},
	} {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			assert := assert.New(t)
			require := require.New(t)

			fake := &fakeClickHouse{} // starts down
			srv := httptest.NewServer(fake)
			defer srv.Close()

			base, uploadDir := newTestBase(t, srv.URL, func(c *Config) { c.TableName = tt.table })
			u := tt.setup(base)

			// file1 holds test.metric.one, file2 holds test.metric.one (again)
			// plus test.metric.two: the shared series must be sent exactly
			// once for the whole batch
			one := testPoint() // path "test.metric.one"
			two := one
			two.path = "test.metric.two"

			writeSpoolPoints(t, uploadDir, "default.10", []point{one})
			writeSpoolPoints(t, uploadDir, "default.11", []point{one, two})

			base.Enqueue("default.10")
			base.Enqueue("default.11")
			require.NoError(base.Start())
			defer base.Stop()

			// doomed attempt while the server is down
			require.Eventually(func() bool { return len(fake.snapshot()) >= 1 }, 5*time.Second, 10*time.Millisecond,
				"the batch must be attempted while the server is down")

			assert.Zero(u.existsCache.Count(), "the cache must stay untouched while the batch fails")

			fake.up.Store(true)

			// the retry succeeds and only then commits the cache
			require.Eventually(func() bool {
				return len(fake.snapshot()) >= 2 && u.existsCache.Count() >= 2
			}, 2*time.Second, 10*time.Millisecond, "the batch must succeed and the cache must be committed once")

			recs := fake.snapshot()
			assert.Equal(tt.wantNameHits, bytes.Count(recs[1].body, []byte("test.metric.one")),
				"a series emitted by an earlier file of the batch must not be emitted again")
		})
	}
}

func TestBatchDisabledKeepsOldBehavior(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	fake := &fakeClickHouse{}
	fake.up.Store(true)
	srv := httptest.NewServer(fake)
	defer srv.Close()

	noToken := false
	base, uploadDir := newTestBase(t, srv.URL, func(c *Config) {
		c.MaxFilesPerInsert = 1
		c.InsertDeduplicationToken = &noToken
	})

	names := []string{"default.10", "default.11"}
	for _, name := range names {
		writeSpoolPoints(t, uploadDir, name, []point{testPoint()})
	}

	var finished finishedRecorder
	base.onFinished = finished.add

	_ = NewPoints(base, false)

	for _, name := range names {
		base.Enqueue(name)
	}
	require.NoError(base.Start())
	defer base.Stop()

	require.Eventually(func() bool { return len(finished.snapshot()) == 2 }, 5*time.Second, 10*time.Millisecond,
		"both files must be uploaded one by one")

	recs := fake.snapshot()
	require.Len(recs, 2, "one INSERT per file when batching is disabled")
	for i, rec := range recs {
		assert.Equal(1, countRowBinaryRows(t, rec.body), "INSERT %d must carry a single file", i)
		assert.Empty(rec.token, "INSERT %d must not carry a dedup token when it is disabled", i)
	}

	assert.ElementsMatch(names, finished.snapshot())

	for _, name := range names {
		assert.True(markerExists(t, uploadDir, name), "finished marker %s must exist", "_"+name)
	}
}
