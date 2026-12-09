package receiver

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
)

// Admission is the pause/resume gate for incoming data. It is satisfied by
// *spool.Budget; the receiver package deliberately does not import spool.
type Admission interface {
	// Accepting reports whether new data may be accepted.
	Accepting() bool
	// Changed returns a channel closed on the next Accepting flip. Call it
	// again after each flip for the next one.
	Changed() <-chan struct{}
}

// alwaysAccepting is the default gate: it never pauses.
type alwaysAccepting struct{}

func (alwaysAccepting) Accepting() bool { return true }
func (alwaysAccepting) Changed() <-chan struct{} {
	return neverChanged
}

var neverChanged = make(chan struct{})

const (
	acceptInitialDelay = 5 * time.Millisecond
	acceptMaxDelay     = 1 * time.Second

	// rebindRetryDelay is how long to wait before retrying a failed re-bind.
	rebindRetryDelay = 1 * time.Second
)

// nextAcceptDelay returns the next accept retry delay: it starts at 5 ms and
// doubles up to 1 s.
func nextAcceptDelay(prev time.Duration) time.Duration {
	if prev <= 0 {
		return acceptInitialDelay
	}
	if next := prev * 2; next <= acceptMaxDelay {
		return next
	}
	return acceptMaxDelay
}

func (base *Base) accepting() bool {
	return base.admission == nil || base.admission.Accepting()
}

func boolToPaused(paused bool) int64 {
	if paused {
		return 1
	}
	return 0
}

func (base *Base) gateChanged() <-chan struct{} {
	if base.admission == nil {
		return nil
	}
	return base.admission.Changed()
}

// boundAddr returns the address the listener was bound to. It is stable
// across pause/resume re-binds (port 0 keeps the same port).
func (base *Base) boundAddr() net.Addr {
	base.gateMu.Lock()
	defer base.gateMu.Unlock()
	return base.boundListenerAddr
}

// setGateListener stores the current listener; the bound address is tracked
// from it so Addr() stays stable across re-binds. It also bumps the listener
// generation, so a watcher observing a stale pause never closes a listener
// the accept loop has since replaced.
func (base *Base) setGateListener(ln *net.TCPListener) {
	base.gateMu.Lock()
	base.gateListener = ln
	base.gateListenerGen++
	if ln != nil {
		base.boundListenerAddr = ln.Addr()
	}
	base.gateMu.Unlock()
}

func (base *Base) takeGateListener() *net.TCPListener {
	base.gateMu.Lock()
	defer base.gateMu.Unlock()
	ln := base.gateListener
	base.gateListener = nil
	return ln
}

func (base *Base) closeGateListener() {
	base.gateMu.Lock()
	ln := base.gateListener
	base.gateListener = nil
	base.gateMu.Unlock()
	if ln != nil {
		ln.Close()
	}
}

// gateListenerGeneration snapshots the generation of the currently stored
// listener. A watcher snapshots it before acting on a pause observation and
// closes only via closeGateListenerIfGen, so a pause→resume pair the accept
// loop has already full-processed cannot leave it closing a fresh listener.
func (base *Base) gateListenerGeneration() uint64 {
	base.gateMu.Lock()
	defer base.gateMu.Unlock()
	return base.gateListenerGen
}

// closeGateListenerIfGen closes the currently stored listener only if it is
// still the one from generation gen; a listener bound by a later re-bind
// (gen bumped) is left alone.
func (base *Base) closeGateListenerIfGen(gen uint64) {
	base.gateMu.Lock()
	if base.gateListener != nil && base.gateListenerGen == gen {
		ln := base.gateListener
		base.gateListener = nil
		base.gateMu.Unlock()
		ln.Close()
		return
	}
	base.gateMu.Unlock()
}

func (base *Base) trackConn(conn net.Conn) net.Conn {
	base.gateMu.Lock()
	if base.conns == nil {
		base.conns = make(map[net.Conn]struct{})
	}
	tracked := &trackedConn{Conn: conn, base: base}
	base.conns[tracked] = struct{}{}
	base.gateMu.Unlock()
	return tracked
}

// closeTrackedConns closes all active connections and returns how many.
func (base *Base) closeTrackedConns() uint64 {
	base.gateMu.Lock()
	conns := base.conns
	base.conns = nil
	base.gateMu.Unlock()

	for conn := range conns {
		conn.Close()
	}
	return uint64(len(conns))
}

type trackedConn struct {
	net.Conn
	base *Base
}

func (c *trackedConn) Close() error {
	c.base.gateMu.Lock()
	delete(c.base.conns, c)
	c.base.gateMu.Unlock()
	return c.Conn.Close()
}

// watchGateListener runs the race-free gate wait loop (take the Changed()
// channel first, then read Accepting, then wait on the channel) and, when it
// observes the gate paused, closes the current gate listener via
// closeGateListenerIfGen: that unblocks a blocking Accept in serveGated with
// net.ErrClosed, which puts the serve loop into its pause branch. It exits
// when ctx is done. Started by serveGated via base.Go.
func (base *Base) watchGateListener(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		// Race-free read: take the channel FIRST, so a flip in between
		// closes it and the wait below returns immediately.
		ch := base.gateChanged()
		if ch == nil {
			return // no admission gate: never pauses
		}
		// Snapshot the listener generation BEFORE reading the gate state:
		// on a pause, close the listener only if the accept loop has not
		// replaced it since.
		gen := base.gateListenerGeneration()
		if !base.accepting() {
			base.closeGateListenerIfGen(gen)
		}
		select {
		case <-ch:
		case <-ctx.Done():
			return
		}
	}
}

// watchPausedGauge runs the same race-free wait loop maintaining only
// base.stat.paused (the gauge is 1 while the gate is paused). Started by
// UDP.Listen via base.Go, because unlike the TCP receivers UDP has no
// serveGated loop to do the bookkeeping. Exits when ctx is done.
func (base *Base) watchPausedGauge(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}
		ch := base.gateChanged()
		if ch == nil {
			return // no admission gate: never pauses
		}
		atomic.StoreInt64(&base.stat.paused, boolToPaused(!base.accepting()))
		select {
		case <-ch:
		case <-ctx.Done():
			return
		}
	}
}

func sleepCtx(ctx context.Context, d time.Duration) bool {
	timer := time.NewTimer(d)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return true
	}
}

// serveGated runs the accept loop for a TCP listener, honouring the
// admission gate. It is called right after the initial bind (which Listen
// performs, so bind errors are returned to Listen). A watcher goroutine
// (watchGateListener) closes the listener when the gate pauses, which
// unblocks the loop's Accept; the loop then closes all active connections,
// counts them as rejected and waits race-free on the gate for the resume,
// then re-binds the same address. Accept errors that are not "listener
// closed" back off from 5 ms, doubling to 1 s. Shutdown via ctx never blocks.
func (base *Base) serveGated(ctx context.Context, addr *net.TCPAddr, handle func(net.Conn)) error {
	ln := base.takeGateListener()
	if ln == nil {
		var err error
		if ln, err = net.ListenTCP("tcp", addr); err != nil {
			return err
		}
	}
	base.setGateListener(ln)

	base.Go(base.watchGateListener)

	var delay time.Duration
	paused := false

	for {
		if ctx.Err() != nil {
			base.closeGateListener()
			return nil
		}

		// Race-free gate read: take the channel FIRST, then read the state.
		// A flip in between closes the channel we just took, so every wait
		// below returns immediately and the loop re-derives from scratch.
		ch := base.gateChanged()

		if base.accepting() {
			if paused {
				paused = false
				atomic.StoreInt64(&base.stat.paused, 0)
				base.logger.Info("spool gate resumed", zap.String("addr", addr.String()))
			}

			if ln == nil {
				// re-bind the address we bound at start, so port 0 keeps the port
				var err error
				if ln, err = net.ListenTCP("tcp", addr); err != nil {
					base.logger.Warn("failed to re-bind listener", zap.String("addr", addr.String()), zap.Error(err))
					sleepCtx(ctx, rebindRetryDelay)
					continue
				}
				base.setGateListener(ln)
				delay = 0
			}

			// Blocking accept without a deadline: the gate watcher closes
			// the listener on pause, which unblocks us with net.ErrClosed.
			conn, err := ln.Accept()
			if err != nil {
				if ctx.Err() != nil {
					continue // loop top shuts down
				}
				if errors.Is(err, net.ErrClosed) {
					ln = nil // closed on pause (by the watcher) or on shutdown
					continue
				}
				delay = nextAcceptDelay(delay)
				base.logger.Warn("failed to accept connection", zap.Error(err))
				sleepCtx(ctx, delay)
				continue
			}
			delay = 0

			tracked := base.trackConn(conn)
			base.Go(func(ctx context.Context) {
				handle(tracked)
				tracked.Close()
			})
			continue
		}

		// paused: close the listener and all active connections, count them
		// as rejected, and wait for the gate to open again.
		if !paused {
			paused = true
			atomic.StoreInt64(&base.stat.paused, 1)
			base.closeGateListener()
			ln = nil
			rejected := base.closeTrackedConns()
			if rejected > 0 {
				atomic.AddUint64(&base.stat.rejected, rejected)
			}
			base.logger.Warn("spool full: closed listener and active connections",
				zap.String("addr", addr.String()), zap.Uint64("rejected", rejected))
		}

		if ch == nil {
			// unreachable: a nil gate is always accepting (see gateChanged)
			<-ctx.Done()
			atomic.StoreInt64(&base.stat.paused, 0)
			return nil
		}
		select {
		case <-ch:
		case <-ctx.Done():
			atomic.StoreInt64(&base.stat.paused, 0)
			return nil
		}
		// loop top re-derives from scratch
	}
}
