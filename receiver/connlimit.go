package receiver

import (
	"context"
)

// tryAcquireConnSlot takes one accepted-connection slot. It never blocks: an
// uncapped receiver always succeeds, a full semaphore reports a refusal, and a
// cancelled receiver reports shutdown. Every arm is in a select because a bare
// `base.connSem <- struct{}{}` in the accept loop would hang Stop on the accept
// goroutine once the cap is parked by idle peers.
func (base *Base) tryAcquireConnSlot(ctx context.Context) (acquired, stopped bool) {
	if base.connSem == nil {
		return true, false
	}
	select {
	case base.connSem <- struct{}{}:
		return true, false
	case <-ctx.Done():
		return false, true
	default:
		return false, false
	}
}

// releaseConnSlot returns an accepted-connection slot. It runs from the
// handler goroutine's defer, so no handler exit path (early return on shutdown
// included) can leak a slot and wedge the listener at the cap.
func (base *Base) releaseConnSlot() {
	if base.connSem == nil {
		return
	}
	<-base.connSem
}
