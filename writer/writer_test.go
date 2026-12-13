package writer

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/config"
	"github.com/stretchr/testify/require"
)

// TestCloseChunkFinalizeErrorReported pins that a chunk whose finalization
// fails is still published with its full payload, and that the failure is
// visible: writeErrors counts it exactly once and a clean close counts
// nothing.
func TestCloseChunkFinalizeErrorReported(t *testing.T) {
	dir := t.TempDir()
	uploadDir := filepath.Join(dir, "graphite")
	require.NoError(t, os.Mkdir(uploadDir, 0755))

	// switchSize rotates on size, so a chunk closes without waiting for the
	// 1 h chunk interval.
	in := make(chan *RowBinary.WriteBuffer, 8)
	ai := config.NewChunkAutoInterval()
	ai.SetDefault(time.Hour)
	// uploaders are relative names under the spool dir (see Cleanup)
	w := New(in, dir, 250, ai, config.CompAlgoNone, 0, []string{"graphite"}, nil)
	require.NoError(t, w.Start())
	defer w.Stop()

	push := func() {
		b := RowBinary.GetWriteBuffer()
		b.Write(make([]byte, 100))
		in <- b
	}
	fill := func() {
		for i := 0; i < 3; i++ {
			push()
		}
	}

	published := func() []string {
		entries, err := os.ReadDir(uploadDir)
		require.NoError(t, err)
		names := make([]string, 0, len(entries))
		for _, e := range entries {
			names = append(names, e.Name())
		}
		return names
	}

	writeErrors := func() float64 {
		var v float64
		w.Stat(func(metric string, value float64) {
			if metric == "writeErrors" {
				v = value
			}
		})
		return v
	}

	// Pin: a clean finalization must not count anything.
	fill()
	require.Eventually(t, func() bool { return len(published()) == 1 }, 5*time.Second, 10*time.Millisecond,
		"the first chunk was never closed")
	require.Zero(t, writeErrors(), "a clean close must not count a write error")

	// Now make the finalization of the second chunk fail as if the last
	// flush hit ENOSPC.
	var enospc error = syscall.ENOSPC
	w.failFinalize.Store(&enospc)

	fill()
	require.Eventually(t, func() bool { return len(published()) == 2 }, 5*time.Second, 10*time.Millisecond,
		"the chunk with the failing finalization was never closed")
	w.failFinalize.Store(nil)

	// The failure is visible and counted exactly once.
	require.Equal(t, float64(1), writeErrors(), "a failed finalization must be counted exactly once")

	// The chunk is still published, with its full payload: the finalization
	// error must not truncate it or keep it out of the uploader queue.
	require.Eventually(t, func() bool {
		for _, name := range published() {
			fi, err := os.Stat(filepath.Join(uploadDir, name))
			if err != nil || fi.Size() != 300 {
				return false
			}
		}
		return true
	}, 5*time.Second, 10*time.Millisecond,
		"both chunks, including the one that failed finalization, must be published with their full payload")
}
