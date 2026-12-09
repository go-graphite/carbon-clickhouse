package uploader

import (
	"context"
	"sync"
	"sync/atomic"
	"time"
)

var shardCount = 1024

// A "thread" safe map of type string:Anything.
// To avoid lock bottlenecks this map is dived to several (shardCount) map shards.
type CMap []*CMapShard

// A "thread" safe string to anything map.
type CMapShard struct {
	sync.RWMutex // Read Write mutex, guards access to internal map.
	items        map[string]int64
}

// Creates a new concurrent map.
func NewCMap() CMap {
	m := make(CMap, shardCount)
	for i := 0; i < shardCount; i++ {
		m[i] = &CMapShard{items: make(map[string]int64)}
	}
	return m
}

// hash function
// @TODO: try crc32 or something else?
func fnv32(key string) uint32 {
	hash := uint32(2166136261)
	const prime32 = uint32(16777619)
	for i := 0; i < len(key); i++ {
		hash *= prime32
		hash ^= uint32(key[i])
	}
	return hash
}

// Returns the number of elements within the map.
func (m CMap) Count() int {
	count := 0
	for i := 0; i < shardCount; i++ {
		shard := m[i]
		shard.RLock()
		count += len(shard.items)
		shard.RUnlock()
	}
	return count
}

func (m CMap) Clear() int {
	count := 0
	for i := 0; i < shardCount; i++ {
		shard := m[i]
		shard.Lock()
		shard.items = make(map[string]int64)
		shard.Unlock()
	}
	return count
}

// Returns shard under given key
func (m CMap) GetShard(key string) *CMapShard {
	// @TODO: remove type casts
	return m[uint(fnv32(key))%uint(shardCount)]
}

// Retrieves an element from map under given key.
func (m CMap) Exists(key string) bool {
	// Get shard
	shard := m.GetShard(key)
	shard.RLock()
	// Get item from shard.
	_, ok := shard.items[key]
	shard.RUnlock()
	return ok
}

// Sets the given value under the specified key.
func (m CMap) Add(key string, value int64) {
	shard := m.GetShard(key)
	shard.Lock()
	shard.items[key] = value
	shard.Unlock()
}

// Merge inserts all keys with the given value. When spread > 0 each value is
// jittered by fnv32(key) % spread, so entries inserted together do not all
// expire in the same minute (upstream #130).
func (m CMap) Merge(keys map[string]bool, value int64, spread int64) {
	for key := range keys {
		v := value
		if spread > 0 {
			v -= int64(fnv32(key) % uint32(spread))
		}
		m.Add(key, v)
	}
}

func (m CMap) Expire(ctx context.Context, ttl time.Duration) (int, int64) {
	deadline := time.Now().Add(-ttl).Unix()

	count := 0
	min := time.Now().Unix()

	for i := 0; i < shardCount; i++ {
		select {
		case <-ctx.Done():
			return count, min
		default:
			// pass
		}

		shard := m[i]
		shard.Lock()
		for k, v := range shard.items {
			if v < deadline {
				delete(shard.items, k)
				count++
			} else if v < min {
				min = v
			}
		}
		shard.Unlock()
	}
	return count, min
}

func (m CMap) ExpireWorker(ctx context.Context, ttl time.Duration, expiredCounter *uint32) {
	for {
		interval := time.Minute
		// @TODO: adaptive interval, based on min value from prev Expire run

		select {
		case <-ctx.Done():
			return
		case <-time.After(interval):
			cnt, _ := m.Expire(ctx, ttl)
			if expiredCounter != nil {
				atomic.AddUint32(expiredCounter, uint32(cnt))
			}
		}
	}
}
