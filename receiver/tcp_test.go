package receiver

import (
	"bytes"
	"context"
	"net"
	"runtime"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/RowBinary/reader"
	"github.com/lomik/carbon-clickhouse/helper/tags"
	"github.com/lomik/carbon-clickhouse/helper/tests"
	"github.com/msaf1980/go-stringutils"
)

func TestTCP(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer)
	address, err := tests.GetFreeTCPPort("")
	if err != nil {
		t.Fatal(err)
	}

	tcp, err := New(
		"tcp://"+address,
		tags.DisabledTagConfig(),
		ParseThreads(runtime.GOMAXPROCS(-1)*2),
		WriteChan(writeChan),
		DropFuture(uint32(0)),
		DropPast(uint32(0)),
		DropLongerThan(0),
		ReadTimeout(uint32(120)),
	)
	if err != nil {
		t.Fatal(err)
	}

	var sb stringutils.Builder

	now := uint32(time.Now().Unix())

	points_part1 := []reader.Point{
		{
			Path:      "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			Value:     1.0,
			Timestamp: 1559465760,
			Days:      18049,
		},
		{
			Path:      "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			Value:     2.0,
			Timestamp: 1559465800,
			Days:      18049,
		},
		{
			Path:      "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			Value:     2.0,
			Timestamp: 1559465800,
			Days:      18049,
		},
		{
			// next day
			Path:      "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			Value:     1.0,
			Timestamp: 1662098177,
			Days:      19237,
		},
		{
			// tagged metric
			Path:      "errors?app=carbon-clickhouse&scope=tcp",
			Value:     1.0,
			Timestamp: 1662098177,
			Days:      19237,
		},
	}
	for _, p := range points_part1 {
		pointToBuf(&sb, &p)
	}

	points_part2 := "carbon.age"
	sb.WriteString(points_part2)

	bytes1 := append([]byte{}, sb.Bytes()...)
	sb.Reset()

	// send after 1 sec delay, so increment version
	points_part3 := reader.Point{
		Path:      "nts.carbon-clickhouse.udp.receiver.errors",
		Value:     2.0,
		Timestamp: 1662098177,
		Days:      19237,
	}
	pointToBuf(&sb, &points_part3)

	points_part4 := []reader.Point{
		{
			Path:      "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			Value:     1.1,
			Timestamp: 1559465761,
			Days:      18049,
		},
		{
			Path:      "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			Value:     2.1,
			Timestamp: 1559465801,
			Days:      18049,
		},
		{
			Path:      "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			Value:     2.1,
			Timestamp: 1559465801,
			Days:      18049,
		},
		{
			// next day
			Path:      "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			Value:     1.1,
			Timestamp: 1662098178,
			Days:      19237,
		},
		{
			// tagged metric
			Path:      "errors?app=carbon-clickhouse&scope=tcp",
			Value:     1.1,
			Timestamp: 1662098178,
			Days:      19237,
		},
	}
	for _, p := range points_part4 {
		pointToBuf(&sb, &p)
	}

	wantPoints := append([]reader.Point{}, points_part1...)
	wantPoints = append(wantPoints, reader.Point{
		Path:      points_part2 + points_part3.Path,
		Value:     points_part3.Value,
		Timestamp: points_part3.Timestamp,
		Days:      points_part3.Days,
		Version:   points_part3.Version,
	})
	wantPoints = append(wantPoints, points_part4...)

	// simulate writer
	var rawBuf bytes.Buffer
	rawBuf.Grow(524288)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case b := <-writeChan:
				rawBuf.Write(b.Bytes())
				b.Release()
			case <-ctx.Done():
				return
			}
		}
	}()

	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		tcp.Stop()
		cancel()
		t.Fatal(err)
	}

	conn.SetDeadline(time.Now().Add(time.Second))
	if _, err = conn.Write(bytes1); err != nil {
		conn.Close()
		tcp.Stop()
		cancel()
		t.Fatal(err)
	}

	time.Sleep(time.Second)

	conn.SetDeadline(time.Now().Add(time.Second))
	if _, err = conn.Write(sb.Bytes()); err != nil {
		conn.Close()
		tcp.Stop()
		cancel()
		t.Fatal(err)
	}

	if err = conn.Close(); err != nil {
		tcp.Stop()
		cancel()
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	tcp.Stop()
	cancel()
	wg.Wait()

	verifyIndexUploaded(t, &rawBuf, wantPoints, now, uint32(time.Now().Unix()))
}

// TestTCPConnectionCap pins the accepted-connection cap from the security
// audit (receiver/tcp.go:TCP.HandleConnection:no-accepted-connection-cap).
// Every accepted peer pins one handler goroutine and one 256 KiB parse
// Buffer, so an unauthenticated peer that opens thousands of idle
// connections pins memory and goroutines without sending a byte: 1000
// loopback connections pinned 260 MiB before the cap existed.
func TestTCPConnectionCap(t *testing.T) {
	const (
		maxConns = 100 // MaxConnections below
		dials    = 200 // 2x the cap: the excess must be refused, not parked
	)

	probe := GetBuffer()
	bufSize := int64(len(probe.Body))
	probe.Release()

	newReceiver := func(t *testing.T) *TCP {
		t.Helper()
		rcv, err := New(
			"tcp://127.0.0.1:0",
			tags.DisabledTagConfig(),
			ParseThreads(1),
			WriteChan(make(chan *RowBinary.WriteBuffer, 16)),
			DropFuture(uint32(0)),
			DropPast(uint32(0)),
			DropLongerThan(0),
			ReadTimeout(uint32(0)),
			MaxConnections(maxConns),
		)
		if err != nil {
			t.Fatal(err)
		}
		tcp, ok := rcv.(*TCP)
		if !ok {
			t.Fatalf("New returned %T, want *TCP", rcv)
		}
		return tcp
	}

	dialAll := func(t *testing.T, addr string, n int) []net.Conn {
		t.Helper()
		conns := make([]net.Conn, 0, n)
		for i := 0; i < n; i++ {
			conn, err := net.DialTimeout("tcp", addr, 2*time.Second)
			if err != nil {
				for _, c := range conns {
					c.Close()
				}
				t.Fatalf("dial %d/%d: %v", i+1, n, err)
			}
			conns = append(conns, conn)
		}
		return conns
	}

	// waitFor polls cond until it holds or d elapses; it returns whether cond
	// held, so the caller reports the final state in the failure message.
	waitFor := func(d time.Duration, cond func() bool) bool {
		deadline := time.Now().Add(d)
		for {
			if cond() {
				return true
			}
			if time.Now().After(deadline) {
				return false
			}
			time.Sleep(5 * time.Millisecond)
		}
	}

	t.Run("excess connections are refused", func(t *testing.T) {
		tcp := newReceiver(t)
		defer tcp.Stop()

		addr := tcp.Addr().String()

		runtime.GC()
		var before runtime.MemStats
		runtime.ReadMemStats(&before)
		baselineGoroutines := runtime.NumGoroutine()

		conns := dialAll(t, addr, dials)
		closed := false
		defer func() {
			if !closed {
				for _, c := range conns {
					c.Close()
				}
			}
		}()

		// The accept loop has classified every dial once the cap is full and
		// the excess is counted as rejected.
		settled := waitFor(5*time.Second, func() bool {
			return atomic.LoadInt64(&tcp.stat.active) == maxConns &&
				atomic.LoadUint64(&tcp.stat.rejected) >= dials-maxConns
		})
		active := atomic.LoadInt64(&tcp.stat.active)
		rejected := atomic.LoadUint64(&tcp.stat.rejected)
		if !settled {
			t.Fatalf("after %d connections: active=%d rejected=%d, want active=%d rejected>=%d (no accepted-connection cap)",
				dials, active, rejected, maxConns, dials-maxConns)
		}

		// The public metric surface must report the refusals. One Stat call:
		// counters are consumed by reporting, so read them all at once.
		metrics := make(map[string]float64)
		tcp.Stat(func(metric string, value float64) {
			metrics[metric] = value
		})
		if v := metrics["active"]; v != maxConns {
			t.Errorf("active metric: got %v, want %d", v, maxConns)
		}
		if v := metrics["rejected"]; v < dials-maxConns {
			t.Errorf("rejected metric: got %v, want >= %d", v, dials-maxConns)
		}

		// A refused peer is closed immediately: it never got a handler or a
		// parse Buffer, so nothing is reading its socket. Accepted peers keep
		// their idle connection open (no read deadline in this receiver).
		var refused int64
		var readers sync.WaitGroup
		for _, conn := range conns {
			readers.Add(1)
			go func(conn net.Conn) {
				defer readers.Done()
				_ = conn.SetReadDeadline(time.Now().Add(time.Second))
				var b [1]byte
				if _, err := conn.Read(b[:]); err != nil {
					if nerr, ok := err.(net.Error); ok && nerr.Timeout() {
						return // still open: a handler is parked on it
					}
					atomic.AddInt64(&refused, 1)
				}
			}(conn)
		}
		readers.Wait()
		if refused < dials-maxConns {
			t.Fatalf("peers closed by the receiver: got %d, want >= %d (excess connections must not be tracked)",
				refused, dials-maxConns)
		}

		// Heap: the cap is what bounds the pinned parse Buffers, so the live
		// heap may not grow past maxConns buffers (with room for the rest).
		runtime.GC()
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		growth := int64(after.HeapAlloc) - int64(before.HeapAlloc)
		limit := maxConns * bufSize * 3 / 2
		if growth > limit {
			t.Fatalf("heap grew by %d bytes (%d KiB) with %d connections, want <= %d bytes (%d x %d KiB + slop)",
				growth, growth/1024, dials, limit, maxConns, bufSize/1024)
		}

		for _, c := range conns {
			c.Close()
		}
		closed = true

		// Every slot must come back before the listener is stopped.
		if !waitFor(5*time.Second, func() bool {
			return atomic.LoadInt64(&tcp.stat.active) == 0
		}) {
			t.Fatalf("active gauge after closing peers: got %d, want 0", atomic.LoadInt64(&tcp.stat.active))
		}

		// Slots must be recycled, not just released: the same listener must
		// admit a full second generation. A cap that leaks slots on
		// connection close would park the accept loop here.
		second := dialAll(t, addr, maxConns)
		defer func() {
			for _, c := range second {
				c.Close()
			}
		}()
		if !waitFor(5*time.Second, func() bool {
			return atomic.LoadInt64(&tcp.stat.active) == maxConns
		}) {
			t.Fatalf("after re-dialing %d: active=%d, want %d (connection slots were not recycled)",
				maxConns, atomic.LoadInt64(&tcp.stat.active), maxConns)
		}

		tcp.Stop()

		// Nothing may leak: closing the peers releases every handler, slot and
		// goroutine, and Stop has already waited for all tracked goroutines.
		if !waitFor(5*time.Second, func() bool {
			return runtime.NumGoroutine() <= baselineGoroutines+5
		}) {
			t.Fatalf("goroutines: got %d after teardown, want <= %d", runtime.NumGoroutine(), baselineGoroutines+5)
		}
		if v := atomic.LoadInt64(&tcp.stat.active); v != 0 {
			t.Fatalf("active gauge after teardown: got %d, want 0", v)
		}
	})

	// TestTCPConnectionCap/stop: Stop must return even while every slot is
	// parked by an idle peer. The slot acquire happens in the accept loop
	// on the receiver context, so it cannot wedge the accept loop; this
	// pins that Stop terminates despite the parked slots.
	t.Run("stop returns with connections parked at the cap", func(t *testing.T) {
		tcp := newReceiver(t)
		defer tcp.Stop()

		addr := tcp.Addr().String()

		conns := dialAll(t, addr, maxConns)
		defer func() {
			for _, c := range conns {
				c.Close()
			}
		}()

		if !waitFor(5*time.Second, func() bool {
			return atomic.LoadInt64(&tcp.stat.active) == maxConns
		}) {
			t.Fatalf("active connections: got %d, want %d (all slots parked before Stop)",
				atomic.LoadInt64(&tcp.stat.active), maxConns)
		}

		stopDone := make(chan struct{})
		go func() {
			tcp.Stop()
			close(stopDone)
		}()

		select {
		case <-stopDone:
		case <-time.After(3 * time.Second):
			t.Fatal("Stop() did not return within 3s with connections parked at the cap")
		}

		// The listener is gone after Stop: a fresh dial is refused.
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			conn.Close()
		}
		if err == nil {
			t.Fatal("dial after Stop succeeded, want refused: listener leaked")
		}
	})
}
