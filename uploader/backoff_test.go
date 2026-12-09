package uploader

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestBackoffSequence(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	b := newBackoff(time.Second, 60*time.Second)
	b.noJitter = true

	// no wait while healthy
	require.NoError(b.Wait(context.Background()))

	want := []time.Duration{
		1 * time.Second,
		2 * time.Second,
		4 * time.Second,
		8 * time.Second,
		16 * time.Second,
		32 * time.Second,
		60 * time.Second, // capped at max
		60 * time.Second,
	}
	for _, d := range want {
		b.Failure()
		assert.True(b.Failing())
		assert.Equal(d, b.currentDelay(), "delay must grow x2 up to max")
	}

	b.Success()
	assert.False(b.Failing())
	require.NoError(b.Wait(context.Background()))
	assert.Equal(time.Duration(0), b.currentDelay(), "Success must reset the delay")

	b.Failure()
	assert.Equal(1*time.Second, b.currentDelay(), "Failure after Success must restart at min")
}

func TestBackoffWait(t *testing.T) {
	assert := assert.New(t)
	require := require.New(t)

	b := newBackoff(20*time.Millisecond, 1*time.Second)
	b.noJitter = true

	// healthy: Wait returns immediately
	start := time.Now()
	require.NoError(b.Wait(context.Background()))
	assert.Less(time.Since(start), b.max)

	// one failure: Wait blocks for the current delay
	b.Failure()
	start = time.Now()
	require.NoError(b.Wait(context.Background()))
	assert.GreaterOrEqual(time.Since(start), b.min/2) // tolerate timer slack

	// cancelled context: Wait returns the ctx error
	ctx, cancel := context.WithCancel(context.Background())
	b.Failure() // delay is now 2x min
	go func() {
		time.Sleep(5 * time.Millisecond)
		cancel()
	}()
	start = time.Now()
	err := b.Wait(ctx)
	assert.Error(err)
	assert.Equal(context.Canceled, err)
	assert.Less(time.Since(start), b.max)
}

func TestBackoffConcurrency(t *testing.T) {
	assert := assert.New(t)

	b := newBackoff(time.Millisecond, 2*time.Millisecond)

	var wg sync.WaitGroup
	for i := 0; i < 4; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			for j := 0; j < 100; j++ {
				b.Failure()
				_ = b.Wait(ctx)
				b.Failing()
				b.Success()
			}
		}()
	}
	wg.Wait()
	assert.False(b.Failing())
}

func (b *backoff) currentDelay() time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.delay
}
