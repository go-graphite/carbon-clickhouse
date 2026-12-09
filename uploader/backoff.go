package uploader

import (
	"context"
	"math/rand"
	"sync"
	"time"
)

// backoff is a shared per-uploader exponential backoff. While any upload is
// failing, every attempt waits for the current delay (min, x2 on each failure,
// capped at max, with optional jitter) before it is made again. Success resets
// it. It is safe for concurrent use by all threads of one uploader.
type backoff struct {
	mu       sync.Mutex
	min      time.Duration
	max      time.Duration
	noJitter bool // used by tests to get deterministic delays

	delay time.Duration // current delay; 0 means not failing
	next  time.Time     // earliest time the next Wait() may pass
}

func newBackoff(min, max time.Duration) *backoff {
	return &backoff{min: min, max: max}
}

// Failure records a failed attempt: the delay doubles (capped at max) and the
// next attempt may only be made after the new delay.
func (b *backoff) Failure() {
	b.mu.Lock()
	defer b.mu.Unlock()

	if b.delay == 0 {
		b.delay = b.min
	} else {
		b.delay *= 2
		if b.delay > b.max {
			b.delay = b.max
		}
	}

	d := b.delay
	if !b.noJitter {
		// +/- 20%
		d = time.Duration(float64(d) * (0.8 + 0.4*rand.Float64()))
	}
	b.next = time.Now().Add(d)
}

// Success records a successful attempt and resets the backoff.
func (b *backoff) Success() {
	b.mu.Lock()
	defer b.mu.Unlock()

	b.delay = 0
	b.next = time.Time{}
}

// Failing reports whether the last attempt failed (i.e. the backoff is active
// and the remote is presumed down, so /ping should be probed first).
func (b *backoff) Failing() bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.delay > 0
}

// Wait blocks until it is allowed to make the next attempt, or until ctx is
// done (in which case the ctx error is returned).
func (b *backoff) Wait(ctx context.Context) error {
	b.mu.Lock()
	next := b.next
	b.mu.Unlock()

	if next.IsZero() {
		return nil
	}

	timer := time.NewTimer(time.Until(next))
	defer timer.Stop()

	select {
	case <-timer.C:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
