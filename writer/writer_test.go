package writer

import (
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeAcct is a SpaceAccounting that records all calls under a mutex.
type fakeAcct struct {
	mu       sync.Mutex
	added    []int64
	released []int64
	errs     []error
}

func (f *fakeAcct) Add(n int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.added = append(f.added, n)
}

func (f *fakeAcct) Release(n int64) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.released = append(f.released, n)
}

func (f *fakeAcct) ReportWriteError(err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.errs = append(f.errs, err)
}

func (f *fakeAcct) addedCalls() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.added...)
}

func (f *fakeAcct) releasedCalls() []int64 {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int64(nil), f.released...)
}

func (f *fakeAcct) writeErrors() []error {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]error(nil), f.errs...)
}

func newAutoInterval(d time.Duration) *config.ChunkAutoInterval {
	ai := config.NewChunkAutoInterval()
	ai.SetDefault(d)
	return ai
}

// newTestWriter builds a Writer over dir with a 1 h chunk interval, so
// rotations happen only via the size limit or the broken-chunk flag.
func newTestWriter(t *testing.T, dir string, switchSize int64, uploaders []string, acct SpaceAccounting) (*Writer, chan *RowBinary.WriteBuffer) {
	t.Helper()
	in := make(chan *RowBinary.WriteBuffer, 4)
	w := New(in, dir, switchSize, newAutoInterval(time.Hour), config.CompAlgoNone, 0, uploaders, nil, acct)
	return w, in
}

func writeSpoolFile(t *testing.T, dir, name string, size int) {
	t.Helper()
	require.NoError(t, os.WriteFile(filepath.Join(dir, name), []byte(strings.Repeat("x", size)), 0644))
}

func inProgressNames(w *Writer) []string {
	w.RLock()
	defer w.RUnlock()
	names := make([]string, 0, len(w.inProgress))
	for name := range w.inProgress {
		names = append(names, name)
	}
	return names
}

func TestCleanupRelinksOrphans(t *testing.T) {
	dir := t.TempDir()
	writeSpoolFile(t, dir, "default.1", 10)
	writeSpoolFile(t, dir, "default.2", 10)

	acct := &fakeAcct{}
	w, _ := newTestWriter(t, dir, 0, []string{"graphite"}, acct)

	// default.2 is the current write target; the sweep must never link it.
	w.Lock()
	w.inProgress[filepath.Join(dir, "default.2")] = true
	w.Unlock()

	// First sweep re-creates the symlink lost on ENOSPC.
	require.NoError(t, w.Cleanup())

	link := filepath.Join(dir, "graphite", "default.1")
	fi, err := os.Lstat(link)
	require.NoError(t, err)
	require.NotZero(t, fi.Mode()&os.ModeSymlink)

	target, err := os.Readlink(link)
	require.NoError(t, err)
	require.Equal(t, filepath.Join("..", "default.1"), target)

	_, err = os.Lstat(filepath.Join(dir, "graphite", "default.2"))
	require.True(t, os.IsNotExist(err), "in-progress files must not be linked")

	// Link() is idempotent: a second sweep must not fail or duplicate links.
	require.NoError(t, w.Cleanup())
	fi, err = os.Lstat(link)
	require.NoError(t, err)
	require.NotZero(t, fi.Mode()&os.ModeSymlink)
}

func TestCleanupContinuesPastErrors(t *testing.T) {
	dir := t.TempDir()
	writeSpoolFile(t, dir, "default.1", 10)
	writeSpoolFile(t, dir, "default.2", 20)

	tables := []string{"a"}
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "a"), 0755))

	// Both files are fully uploaded (markers present), but the "_default.1"
	// marker is a non-empty directory, so its removal fails with ENOTEMPTY.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a", "_default.2"), nil, 0644))
	require.NoError(t, os.Mkdir(filepath.Join(dir, "a", "_default.1"), 0755))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a", "_default.1", "blocker"), nil, 0644))

	acct := &fakeAcct{}
	w, _ := newTestWriter(t, dir, 0, tables, acct)

	// The error on the first file must not abort the sweep.
	require.NoError(t, w.Cleanup())

	// The second file was still removed and released.
	_, err := os.Stat(filepath.Join(dir, "default.2"))
	require.True(t, os.IsNotExist(err))
	_, err = os.Stat(filepath.Join(dir, "a", "_default.2"))
	require.True(t, os.IsNotExist(err))
	assert.Equal(t, []int64{10, 20}, acct.releasedCalls())
}

func TestUploadedRemovesWhenAllTablesDone(t *testing.T) {
	dir := t.TempDir()
	writeSpoolFile(t, dir, "default.1", 42)

	tables := []string{"a", "b"}
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "a"), 0755))
	require.NoError(t, os.MkdirAll(filepath.Join(dir, "b"), 0755))

	acct := &fakeAcct{}
	w, _ := newTestWriter(t, dir, 0, tables, acct)

	// Only table "a" is done: the chunk must stay.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "a", "_default.1"), nil, 0644))
	w.Uploaded("default.1")

	_, err := os.Stat(filepath.Join(dir, "default.1"))
	require.NoError(t, err)
	assert.Empty(t, acct.releasedCalls())

	// Once "b" is done too, the chunk and both markers are removed and the
	// size is released exactly once.
	require.NoError(t, os.WriteFile(filepath.Join(dir, "b", "_default.1"), nil, 0644))
	w.Uploaded("default.1")

	_, err = os.Stat(filepath.Join(dir, "default.1"))
	require.True(t, os.IsNotExist(err))
	_, err = os.Stat(filepath.Join(dir, "a", "_default.1"))
	require.True(t, os.IsNotExist(err))
	_, err = os.Stat(filepath.Join(dir, "b", "_default.1"))
	require.True(t, os.IsNotExist(err))
	require.Equal(t, []int64{42}, acct.releasedCalls())

	// Calling again with the file already gone (race with the sweep) must
	// not release a second time.
	w.Uploaded("default.1")
	require.Equal(t, []int64{42}, acct.releasedCalls())
}

func TestRotationReportsSize(t *testing.T) {
	dir := t.TempDir()
	acct := &fakeAcct{}
	w, in := newTestWriter(t, dir, 250, []string{"graphite"}, acct)
	require.NoError(t, w.Start())
	defer w.Stop()

	for i := 0; i < 3; i++ {
		b := RowBinary.GetWriteBuffer()
		b.Write(make([]byte, 100))
		in <- b
	}

	// Size-based rotation: once the accumulated size reaches switchSize the
	// next tick closes the chunk and reports its on-disk size before the
	// onFinish callback is invoked.
	var adds []int64
	deadline := time.Now().Add(5 * time.Second)
	for {
		adds = acct.addedCalls()
		if len(adds) > 0 || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(10 * time.Millisecond)
	}
	require.NotEmpty(t, adds, "rotation never reported a size")
	require.Equal(t, []int64{300}, adds)

	// A fresh chunk was opened after the rotation.
	entries, err := os.ReadDir(dir)
	require.NoError(t, err)
	files := 0
	for _, e := range entries {
		if !e.IsDir() && strings.HasPrefix(e.Name(), "default.") {
			files++
		}
	}
	require.Equal(t, 2, files)
}

// TestWriteErrorAccountedOncePerChunk pins the per-chunk error accounting: a
// burst of confirm-required buffers landing on a chunk whose writes fail is
// counted and reported exactly once (one writeErrors bump, one
// ReportWriteError), every buffer's confirm fails with the stored error, and
// after the broken chunk rotates on the next tick a fresh buffer confirms
// while the counts stay at 1. Pre-loading the burst before Start() removes
// the race between "send" and the 100 ms rotation tick: the drain cannot
// straddle a rotation.
func TestWriteErrorAccountedOncePerChunk(t *testing.T) {
	dir := t.TempDir()
	acct := &fakeAcct{}
	in := make(chan *RowBinary.WriteBuffer, 8)
	w := New(in, dir, 0, newAutoInterval(time.Hour), config.CompAlgoNone, 0, []string{"graphite"}, nil, acct)

	const burst = 5
	var bufs sync.WaitGroup // each GetWriterBufferWithConfirm Add(1)s it
	errChans := make([]chan error, burst)
	for i := 0; i < burst; i++ {
		errChan := make(chan error, 1)
		errChans[i] = errChan
		b := RowBinary.GetWriterBufferWithConfirm(&bufs, errChan)
		b.Write([]byte("data"))
		in <- b
	}

	// Arm the hook before Start so the very first write on the first chunk
	// fails with the injected error.
	var enospc error = syscall.ENOSPC
	w.failWrites.Store(&enospc)

	require.NoError(t, w.Start())
	defer w.Stop()

	// The whole burst must confirm-or-fail well within the first tick.
	done := make(chan struct{})
	go func() {
		bufs.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("burst buffers were never confirmed nor failed")
	}
	for i, errChan := range errChans {
		select {
		case err := <-errChan:
			require.ErrorIs(t, err, syscall.ENOSPC, "buffer %d", i)
		default:
			t.Fatalf("buffer %d never failed with the injected error", i)
		}
	}

	// Exactly one count and exactly one report for the whole burst.
	stats := map[string]float64{}
	w.Stat(func(metric string, value float64) { stats[metric] = value })
	require.Equal(t, float64(1), stats["writeErrors"], "a broken chunk must be counted exactly once")
	reported := acct.writeErrors()
	require.Len(t, reported, 1, "ReportWriteError must fire exactly once per broken chunk")
	require.ErrorIs(t, reported[0], syscall.ENOSPC)

	// Clear the hook. The drain above involves no sleeps, so this happens
	// far within the first 100 ms tick window, before the broken chunk
	// rotates: the fresh chunk must not fail on a stale hook.
	w.failWrites.Store(nil)

	before := inProgressNames(w)
	require.Len(t, before, 1)
	var current []string
	deadline := time.Now().Add(3 * time.Second)
	for {
		current = inProgressNames(w)
		if (len(current) == 1 && current[0] != before[0]) || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(2 * time.Millisecond)
	}
	require.Len(t, current, 1)
	require.NotEqual(t, before[0], current[0], "broken chunk was not rotated on the tick")

	var wg2 sync.WaitGroup
	errChan2 := make(chan error, 1)
	b2 := RowBinary.GetWriterBufferWithConfirm(&wg2, errChan2)
	b2.Write([]byte("more"))
	in <- b2

	wg2Done := make(chan struct{})
	go func() {
		wg2.Wait()
		close(wg2Done)
	}()
	select {
	case <-wg2Done:
	case <-time.After(5 * time.Second):
		t.Fatal("buffer after rotation was not confirmed in time")
	}
	select {
	case err := <-errChan2:
		t.Fatalf("buffer after rotation failed instead of confirming: %v", err)
	default:
	}

	// No further failure happened, and the post-rotation write landed.
	stats = map[string]float64{}
	w.Stat(func(metric string, value float64) { stats[metric] = value })
	require.Equal(t, float64(1), stats["writeErrors"], "writeErrors must stay at 1 across rotation")
	reported = acct.writeErrors()
	require.Len(t, reported, 1)
	require.Greater(t, stats["writtenBytes"], float64(0), "post-rotation chunk must account written bytes")
}

func TestWriterFailsConfirmOnWriteError(t *testing.T) {
	dir := t.TempDir()
	acct := &fakeAcct{}
	w, in := newTestWriter(t, dir, 0, []string{"graphite"}, acct)
	require.NoError(t, w.Start())
	defer w.Stop()

	// Wait for the first chunk file to be opened.
	var first []string
	deadline := time.Now().Add(5 * time.Second)
	for {
		first = inProgressNames(w)
		if len(first) > 0 || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	require.Len(t, first, 1, "writer did not open a first chunk")

	// Inject a write error as if the disk were full.
	var enospc error = syscall.ENOSPC
	w.failWrites.Store(&enospc)

	var wg sync.WaitGroup
	errChan := make(chan error, 1)
	b := RowBinary.GetWriterBufferWithConfirm(&wg, errChan)
	b.Write([]byte("data"))
	in <- b

	select {
	case err := <-errChan:
		require.ErrorIs(t, err, syscall.ENOSPC)
	case <-time.After(5 * time.Second):
		t.Fatal("confirm-required buffer did not fail with the injected error")
	}

	// The error was reported to the space accounting.
	var reported bool
	for _, err := range acct.writeErrors() {
		if errors.Is(err, syscall.ENOSPC) {
			reported = true
			break
		}
	}
	require.True(t, reported, "ReportWriteError was not called with the write error")

	// The writeErrors stat counts write errors.
	stats := map[string]float64{}
	w.Stat(func(metric string, value float64) { stats[metric] = value })
	require.Positive(t, stats["writeErrors"])

	// With the hook cleared the broken chunk must rotate on the next tick
	// even though the (1 h) chunk interval has not elapsed.
	w.failWrites.Store(nil)

	var current []string
	deadline = time.Now().Add(5 * time.Second)
	for {
		current = inProgressNames(w)
		if (len(current) == 1 && current[0] != first[0]) || !time.Now().Before(deadline) {
			break
		}
		time.Sleep(5 * time.Millisecond)
	}
	require.Len(t, current, 1)
	require.NotEqual(t, first[0], current[0], "broken chunk was not rotated")

	// After the rotation the next confirm-required buffer confirms.
	var wg2 sync.WaitGroup
	errChan2 := make(chan error, 1)
	b2 := RowBinary.GetWriterBufferWithConfirm(&wg2, errChan2)
	b2.Write([]byte("more"))
	in <- b2

	done := make(chan struct{})
	go func() {
		wg2.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("buffer after recovery was not confirmed in time")
	}
	select {
	case err := <-errChan2:
		t.Fatalf("buffer after recovery failed instead of confirming: %v", err)
	default:
	}
}
