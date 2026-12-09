package spool

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"path"
	"path/filepath"
	"sort"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// fakeFree is a FreeSpaceFunc backed by an atomic.Uint64.
type fakeFree struct {
	v atomic.Uint64
}

func newFakeFree(free uint64) *fakeFree {
	f := &fakeFree{}
	f.v.Store(free)
	return f
}

func (f *fakeFree) set(free uint64) { f.v.Store(free) }

func (f *fakeFree) fn(path string) (uint64, error) {
	return f.v.Load(), nil
}

func writeNBytes(t *testing.T, path string, n int) {
	t.Helper()
	require.NoError(t, os.WriteFile(path, bytes.Repeat([]byte("x"), n), 0644))
}

func collectStat(b *Budget) map[string]float64 {
	m := map[string]float64{}
	b.Stat(func(metric string, value float64) {
		m[metric] = value
	})
	return m
}

func TestBudgetPausesOnMaxSize(t *testing.T) {
	b := NewBudget(t.TempDir(), Config{MaxSize: 1000}, newFakeFree(1<<30).fn)

	changed := b.Changed()
	b.Add(1000)
	b.Evaluate()

	assert.False(t, b.Accepting(), "size >= max-size must pause")

	select {
	case <-changed:
		// pass
	default:
		t.Fatal("Changed() channel was not closed on pause")
	}
}

func TestBudgetPausesOnMinFree(t *testing.T) {
	f := newFakeFree(200)
	b := NewBudget(t.TempDir(), Config{MinFree: 100}, f.fn)

	b.Evaluate()
	require.True(t, b.Accepting())

	f.set(99) // below min-free
	b.Evaluate()
	assert.False(t, b.Accepting(), "free < min-free must pause")

	f.set(111) // >= min-free + min-free/10 = 110
	b.Evaluate()
	assert.True(t, b.Accepting(), "free >= min-free + min-free/10 must resume")
}

func TestBudgetHysteresis(t *testing.T) {
	b := NewBudget(t.TempDir(), Config{MaxSize: 1000}, newFakeFree(1<<30).fn)

	b.Add(1000)
	b.Evaluate()
	require.False(t, b.Accepting(), "size >= max-size must pause")

	b.Release(50) // size 950, above 90% of max
	b.Evaluate()
	assert.False(t, b.Accepting(), "hysteresis: must stay paused above 90%")

	b.Release(50) // size 900, exactly 90% of max
	b.Evaluate()
	assert.True(t, b.Accepting(), "must resume at <= 90% of max")

	b.Add(50) // size 950 again
	b.Evaluate()
	assert.True(t, b.Accepting(), "must not flip back until max-size is reached")
}

func TestBudgetForcedByENOSPC(t *testing.T) {
	b := NewBudget(t.TempDir(), Config{}, newFakeFree(1<<30).fn)

	b.ReportWriteError(fmt.Errorf("write: %w", syscall.ENOSPC))
	assert.False(t, b.Accepting(), "ENOSPC must force pause even with plenty of free space")
	assert.Equal(t, float64(1), collectStat(b)["pauses"], "forced pause counts as a pause")

	b.Evaluate()
	assert.True(t, b.Accepting(), "forced pause clears on Evaluate meeting the resume condition")
	b.ReportWriteError(syscall.EDQUOT)
	assert.False(t, b.Accepting(), "EDQUOT must force pause too")
	b.Evaluate()
	require.True(t, b.Accepting())

	b.ReportWriteError(io.ErrShortWrite)
	assert.True(t, b.Accepting(), "unrelated write errors must not change state")
	b.Evaluate()
	assert.True(t, b.Accepting())
}

func TestBudgetResync(t *testing.T) {
	dir := t.TempDir()
	writeNBytes(t, filepath.Join(dir, "default.1"), 10)
	writeNBytes(t, filepath.Join(dir, "default.2.lz4"), 20)
	writeNBytes(t, filepath.Join(dir, "other"), 5)
	require.NoError(t, os.Mkdir(filepath.Join(dir, "graphite"), 0755))
	writeNBytes(t, filepath.Join(dir, "graphite", "default.3"), 100)

	b := NewBudget(dir, Config{}, newFakeFree(1<<30).fn)
	require.NoError(t, b.Resync())

	m := collectStat(b)
	assert.Equal(t, float64(30), m["size"], "only top-level default.* regular files count")
}

func TestBudgetResyncSkipsInProgress(t *testing.T) {
	dir := t.TempDir()
	writeNBytes(t, filepath.Join(dir, "default.1"), 10)
	writeNBytes(t, filepath.Join(dir, "default.2"), 20)

	b := NewBudget(dir, Config{}, newFakeFree(1<<30).fn)

	var got []string
	b.SetInProgress(func(p string) bool {
		got = append(got, p)
		return p == filepath.Join(dir, "default.1")
	})
	require.NoError(t, b.Resync())

	assert.Equal(t, float64(20), collectStat(b)["size"], "the in-progress chunk must not be counted")
	sort.Strings(got)
	assert.Equal(t, []string{
		filepath.Join(dir, "default.1"),
		filepath.Join(dir, "default.2"),
	}, got, "Resync must consult the predicate with the full joined path")

	// Clearing the predicate counts the file again.
	b.SetInProgress(nil)
	require.NoError(t, b.Resync())
	assert.Equal(t, float64(30), collectStat(b)["size"])
}

// TestBudgetResyncInProgressPathFormat pins the path contract between the
// writer and the budget: the writer keys inProgress by path.Join(w.path,
// name), Resync passes filepath.Join(b.path, name). The two must produce
// identical strings even for a data path configured with a trailing slash,
// otherwise the skip would never match and the double-count survives.
func TestBudgetResyncInProgressPathFormat(t *testing.T) {
	raw := t.TempDir() + string(os.PathSeparator) // trailing slash

	// Cross-check the two Join flavors on the configured path itself.
	assert.Equal(t, path.Join(raw, "default.1"), filepath.Join(raw, "default.1"),
		"path.Join and filepath.Join must agree on the configured data path")

	writeNBytes(t, filepath.Join(raw, "default.1"), 10)
	writeNBytes(t, filepath.Join(raw, "default.2"), 20)

	b := NewBudget(raw, Config{}, newFakeFree(1<<30).fn)

	clean := filepath.Join(raw, "default.1")
	b.SetInProgress(func(p string) bool { return p == clean })
	require.NoError(t, b.Resync())

	assert.Equal(t, float64(20), collectStat(b)["size"],
		"a trailing-slash data path must not defeat the in-progress skip")
}

func TestBudgetStartsPausedWhenDiskLow(t *testing.T) {
	b := NewBudget(t.TempDir(), Config{MinFree: 100}, newFakeFree(50).fn)

	require.NoError(t, b.Start(), "low disk at startup must not fail Start()")
	t.Cleanup(b.Stop)

	assert.False(t, b.Accepting(), "free < min-free at startup must start paused")
}

func TestBudgetStat(t *testing.T) {
	f := newFakeFree(500)
	b := NewBudget(t.TempDir(), Config{MaxSize: 1000}, f.fn)
	b.Evaluate()

	m := collectStat(b)
	assert.ElementsMatch(t, []string{"size", "free", "accepting", "pauses"}, keysOf(m))
	assert.Equal(t, float64(0), m["size"])
	assert.Equal(t, float64(500), m["free"])
	assert.Equal(t, float64(1), m["accepting"])
	assert.Equal(t, float64(0), m["pauses"])

	b.Add(1000)
	b.Evaluate() // pause

	m = collectStat(b)
	assert.Equal(t, float64(0), m["accepting"])
	assert.Equal(t, float64(1), m["pauses"], "pauses counts transitions to paused")

	m = collectStat(b)
	assert.Equal(t, float64(0), m["pauses"], "pauses resets after read")
}

func keysOf(m map[string]float64) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	return keys
}
