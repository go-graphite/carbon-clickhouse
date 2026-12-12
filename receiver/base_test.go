package receiver

import (
	"context"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	pickle "github.com/lomik/graphite-pickle"
	"go.uber.org/zap"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/tags"
)

// TestSaveDroppedBounded pins the cost of recording a dropped sample. A single
// pickle frame carries one name shared by every one of its points, so
// re-formatting that name per dropped point costs points x nameLen and pins
// points x nameLen in the dropped ring.
func TestSaveDroppedBounded(t *testing.T) {
	const points = 1000
	const nameLen = 1 << 20

	writeChan := make(chan *RowBinary.WriteBuffer, 4)
	base := &Base{}
	base.Init(zap.NewNop(), tags.DisabledTagConfig(), WriteChan(writeChan), DropPast(3600), ParseThreads(1))

	now := uint32(time.Now().Unix())
	name := strings.Repeat("x", nameLen)
	msgPoints := make([]pickle.DataPoint, points)
	for i := range msgPoints {
		msgPoints[i] = pickle.DataPoint{Timestamp: int64(now) - 7200, Value: 1}
	}
	msg, err := pickle.MarshalMessages([]pickle.Message{{Name: name, Points: msgPoints}})
	if err != nil {
		t.Fatal(err)
	}

	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	base.PickleParseBytes(context.Background(), msg, now)
	runtime.ReadMemStats(&after)

	if got := atomic.LoadUint64(&base.stat.pastDropped); got != points {
		t.Errorf("pastDropped = %d, want %d: every dropped point must still be counted", got, points)
	}

	alloc := after.TotalAlloc - before.TotalAlloc
	t.Logf("input %d bytes, TotalAlloc delta %d bytes", len(msg), alloc)
	if alloc > 10<<20 {
		t.Errorf("TotalAlloc delta = %d bytes for a %d-byte frame, want < 10 MiB: the name is formatted again for every dropped point", alloc, len(msg))
	}

	runtime.GC()
	var live runtime.MemStats
	runtime.ReadMemStats(&live)
	retained := int64(live.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("retained heap delta %d bytes", retained)
	if retained > 2<<20 {
		t.Errorf("retained heap delta = %d bytes, want < 2 MiB: the dropped ring holds the full %d-byte name", retained, nameLen)
	}

	// hardcoded, not derived from droppedNameMax: the 64-byte contract must
	// fail loudly if the constant is bumped, not silently follow it
	wantName := strings.Repeat("x", 61) + "..."
	base.droppedListMu.Lock()
	recorded := make([]string, 0, droppedListSize)
	for _, entry := range base.droppedList {
		if entry != "" {
			recorded = append(recorded, entry)
		}
	}
	base.droppedListMu.Unlock()

	if len(recorded) != 1 {
		t.Errorf("ring holds %d entries for one series dropped %d times, want 1", len(recorded), points)
	}
	if len(recorded) > 0 {
		if !strings.Contains(recorded[0], "name:"+wantName+"\t") {
			t.Errorf("ring entry of %d bytes does not carry the 64-byte truncated name %q", len(recorded[0]), wantName)
		}
		if n := len(strings.Clone(recorded[0])); n > 128 {
			t.Errorf("ring entry is %d bytes, want <= 128 for a 64-byte name bound", n)
		}
	}
	runtime.KeepAlive(base)
}

// TestSaveDroppedBytesPath covers the []byte drop check used by the plain
// receiver: its name argument aliases the parse buffer, so the dedupe must
// clone, not retain the alias.
func TestSaveDroppedBytesPath(t *testing.T) {
	base := &Base{}
	base.Init(zap.NewNop(), tags.DisabledTagConfig(), DropPast(60))

	buf := make([]byte, 8)
	copy(buf, "a.metric")
	now := uint32(time.Now().Unix())
	if !base.isDropBytes(buf, now, now-3600, 1) {
		t.Fatal("isDropBytes did not drop a past-dated point")
	}
	// corrupt the shared buffer: the recorded entry must not follow it
	copy(buf, "XXXXXXXX")

	base.droppedListMu.Lock()
	entry := ""
	for _, e := range base.droppedList {
		if e != "" {
			entry = e
		}
	}
	base.droppedListMu.Unlock()
	if !strings.Contains(entry, "name:a.metric\t") {
		t.Errorf("ring entry %q does not carry the cloned name", entry)
	}

	// The dedup identity must not alias the (now corrupted) parse buffer: a
	// distinct name equal to the corrupted bytes must still be recorded.
	if !base.isDropString("XXXXXXXX", now, now-3600, 1) {
		t.Fatal("isDropString did not drop a second past-dated point")
	}
	base.droppedListMu.Lock()
	recorded := 0
	for _, e := range base.droppedList {
		if e != "" {
			recorded++
		}
	}
	base.droppedListMu.Unlock()
	if recorded != 2 {
		t.Errorf("ring holds %d entries after two distinct series, want 2", recorded)
	}
}

// TestSaveDroppedSharedPrefix: distinct series that share the truncated
// display prefix must each be recorded.
func TestSaveDroppedSharedPrefix(t *testing.T) {
	base := &Base{}
	base.Init(zap.NewNop(), tags.DisabledTagConfig(), DropPast(60))

	now := uint32(time.Now().Unix())
	prefix := strings.Repeat("x", droppedNameMax)
	for _, n := range []string{prefix + ".cpu.first", prefix + ".cpu.second", prefix + ".cpu.second"} {
		base.isDropString(n, now, now-3600, 1)
	}
	if base.droppedListNext != 2 {
		t.Errorf("ring holds %d entries, want 2 (consecutive repeat collapsed, distinct long names kept)", base.droppedListNext)
	}
}

// TestSaveDroppedEmptyName pins the sentinel guard: the ring's "last name"
// starts as the empty string, but the first empty-name drop (the prometheus
// fast path records drops with an empty name) must still be recorded, not
// suppressed by the zero-value collision.
func TestSaveDroppedEmptyName(t *testing.T) {
	base := &Base{}
	base.Init(zap.NewNop(), tags.DisabledTagConfig(), DropPast(60))

	now := uint32(time.Now().Unix())
	for i := 0; i < 5; i++ {
		if !base.isDropString("", now, now-3600, 1) {
			t.Fatal("isDropString did not drop a past-dated empty-name point")
		}
	}

	base.droppedListMu.Lock()
	recorded := 0
	for _, entry := range base.droppedList {
		if entry != "" {
			recorded++
		}
	}
	base.droppedListMu.Unlock()

	if recorded < 1 {
		t.Errorf("empty-name drops recorded %d ring entries, want at least 1", recorded)
	}
}
