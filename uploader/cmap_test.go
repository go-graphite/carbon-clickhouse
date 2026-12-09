package uploader

import (
	"fmt"
	"testing"
)

func TestCMapMergeSpread(t *testing.T) {
	keys := map[string]bool{}
	for i := 0; i < 2000; i++ {
		keys[fmt.Sprintf("19000:a.b.c%d", i)] = true
	}

	const value int64 = 1_000_000
	const spread int64 = 600

	m := NewCMap()
	m.Merge(keys, value, spread)

	if got := m.Count(); got != len(keys) {
		t.Fatalf("Count() = %d, want %d", got, len(keys))
	}

	var minv, maxv int64 = value, 0
	for k := range keys {
		shard := m.GetShard(k)
		shard.RLock()
		v, ok := shard.items[k]
		shard.RUnlock()
		if !ok {
			t.Fatalf("key %q not stored", k)
		}
		if v <= value-spread || v > value {
			t.Fatalf("key %q stored value %d, want in (%d, %d]", k, v, value-spread, value)
		}
		if v < minv {
			minv = v
		}
		if v > maxv {
			maxv = v
		}
	}
	if minv >= value-500 {
		t.Fatalf("min stored value %d, want < %d", minv, value-500)
	}
	if maxv <= value-100 {
		t.Fatalf("max stored value %d, want > %d", maxv, value-100)
	}

	// spread 0 stores the exact value
	m2 := NewCMap()
	m2.Merge(keys, value, 0)
	for k := range keys {
		shard := m2.GetShard(k)
		shard.RLock()
		v, ok := shard.items[k]
		shard.RUnlock()
		if !ok {
			t.Fatalf("spread 0: key %q not stored", k)
		}
		if v != value {
			t.Fatalf("spread 0: key %q stored value %d, want exactly %d", k, v, value)
		}
	}
}
