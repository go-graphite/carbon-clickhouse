package uploader

import (
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
)

// fnv64a is the FNV-1a 64-bit hash of s.
func fnv64a(s string) uint64 {
	const (
		offset = uint64(14695981039346656037)
		prime  = uint64(1099511628211)
	)
	h := offset
	for i := 0; i < len(s); i++ {
		h ^= uint64(s[i])
		h *= prime
	}
	return h
}

// prewriteFraction returns a stable pseudo-random fraction of name in [0,1),
// derived from its FNV-1a hash. It is independent of the cache hash setting
// (hash = "city64" ...), so a series always gets the same pre-write slot.
func prewriteFraction(name string) float64 {
	f := float64(fnv64a(name)) / (1 << 64)
	if f >= 1 {
		// the hash can round up to exactly 1.0 in float64
		return 0
	}
	return f
}

// prewriteDue reports whether the next day's rows of name must be written for
// a point with timestamp ts (whose day is days) at time now.
//
// The series spread is even over the window before the day boundary: each
// series gets a fixed fraction of the window from a hash of its name (see
// prewriteFraction), and the rows for the next day are written on the first
// point after its slot. This moves the daily index rows that would otherwise
// all be written at midnight over the last part of current day, instead of
// writing none early (upstream #130). The boundary is the same
// TimestampToDays used for the Date column, local- or UTC-midnight depending
// on data.utc-date.
//
// Guard: points older than the window (backfill, catch-up after a stop) never
// pre-write: they must not create rows for days that have long passed.
func prewriteDue(name string, ts uint32, days uint16, window time.Duration, now time.Time) bool {
	if window <= 0 {
		return false
	}
	if int64(ts) < now.Unix()-int64(window/time.Second) {
		return false
	}
	return RowBinary.TimestampToDays(ts+uint32(prewriteFraction(name)*window.Seconds())) > days
}
