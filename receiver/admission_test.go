package receiver

import (
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/RowBinary/reader"
	"github.com/lomik/carbon-clickhouse/helper/tags"
)

// fakeGate is an Admission backed by an atomic.Bool and a broadcast channel:
// every flip closes the current channel and replaces it with a fresh one.
type fakeGate struct {
	accepting atomic.Bool

	mu      sync.Mutex
	changed chan struct{}
}

func newFakeGate() *fakeGate {
	g := &fakeGate{changed: make(chan struct{})}
	g.accepting.Store(true)
	return g
}

func (g *fakeGate) Accepting() bool {
	return g.accepting.Load()
}

func (g *fakeGate) Changed() <-chan struct{} {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.changed
}

func (g *fakeGate) flip(accepting bool) {
	g.accepting.Store(accepting)
	g.mu.Lock()
	defer g.mu.Unlock()
	close(g.changed)
	g.changed = make(chan struct{})
}

func (g *fakeGate) Pause()  { g.flip(false) }
func (g *fakeGate) Resume() { g.flip(true) }

func statValue(t *testing.T, rcv Receiver, metric string) float64 {
	t.Helper()
	values := map[string]float64{}
	rcv.Stat(func(metric string, value float64) {
		values[metric] = value
	})
	v, ok := values[metric]
	if !ok {
		t.Fatalf("metric %q missing from Stat", metric)
	}
	return v
}

func recvWriteBuffer(t *testing.T, ch chan *RowBinary.WriteBuffer, d time.Duration) *RowBinary.WriteBuffer {
	t.Helper()
	select {
	case b := <-ch:
		if b == nil {
			t.Fatal("got nil write buffer")
		}
		return b
	case <-time.After(d):
		t.Fatal("timeout waiting for write buffer")
		return nil
	}
}

// waitForRefused dials addr until the connection is refused, giving the
// receiver up to d to close its listener.
func waitForRefused(t *testing.T, addr net.Addr, d time.Duration) {
	t.Helper()
	deadline := time.Now().Add(d)
	var lastErr error
	for {
		conn, err := net.DialTimeout("tcp", addr.String(), time.Second)
		if err == nil {
			conn.Close()
		} else if errors.Is(err, syscall.ECONNREFUSED) {
			return
		} else {
			lastErr = err
		}
		if time.Now().After(deadline) {
			if lastErr != nil {
				t.Fatalf("dial %s while paused: last error %v, want connection refused", addr, lastErr)
			}
			t.Fatalf("dial %s while paused: connection keeps succeeding", addr)
		}
		time.Sleep(20 * time.Millisecond)
	}
}

func TestTCPRefusesWhilePaused(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 1)
	gate := newFakeGate()

	rcv, err := New("tcp://127.0.0.1:0", tags.DisabledTagConfig(),
		ParseThreads(1),
		WriteChan(writeChan),
		WithAdmission(gate),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer rcv.Stop()

	addr := rcv.(*TCP).Addr()
	if addr == nil {
		t.Fatal("nil address")
	}

	ts := uint32(time.Now().Unix())

	// Sanity check: data is accepted and parsed before the pause.
	conn, err := net.DialTimeout("tcp", addr.String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = fmt.Fprintf(conn, "a.b 1.5 %d\n", ts); err != nil {
		conn.Close()
		t.Fatal(err)
	}
	b := recvWriteBuffer(t, writeChan, 2*time.Second)
	verifyIndexUploaded(t, bytes.NewReader(b.Bytes()), []reader.Point{
		{Path: "a.b", Value: 1.5, Timestamp: ts, Days: uint16(ts / 86400)},
	}, 0, uint32(time.Now().Unix()))
	b.Release()

	// Pause: existing connections must be closed, new dials refused.
	gate.Pause()

	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 16)
	if n, err := conn.Read(buf); err == nil {
		conn.Close()
		t.Fatalf("read on paused connection: got %d bytes, want EOF", n)
	}
	conn.Close()

	waitForRefused(t, addr, 3*time.Second)

	if v := statValue(t, rcv, "paused"); v != 1 {
		t.Fatalf("paused gauge: got %v, want 1", v)
	}

	// Resume: the same address must accept again, data flows again.
	gate.Resume()

	var conn2 net.Conn
	deadline := time.Now().Add(3 * time.Second)
	for {
		conn2, err = net.DialTimeout("tcp", addr.String(), time.Second)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("dial after resume: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	defer conn2.Close()

	ts2 := ts + 1
	if _, err = fmt.Fprintf(conn2, "a.b 2.5 %d\n", ts2); err != nil {
		t.Fatal(err)
	}
	b2 := recvWriteBuffer(t, writeChan, 2*time.Second)
	verifyIndexUploaded(t, bytes.NewReader(b2.Bytes()), []reader.Point{
		{Path: "a.b", Value: 2.5, Timestamp: ts2, Days: uint16(ts2 / 86400)},
	}, 0, uint32(time.Now().Unix()))
	b2.Release()
}

// pickleFrame prefixes payload with a 4-byte big-endian length, as expected
// by the pickle receiver.
func pickleFrame(payload []byte) []byte {
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame, uint32(len(payload)))
	copy(frame[4:], payload)
	return frame
}

// picklePoint encodes [((name, (ts, value)),)] as a Python pickle stream,
// which is what graphite sends to the pickle receiver.
func picklePoint(name string, ts uint32, value float64) []byte {
	var b bytes.Buffer
	b.WriteByte('(') // mark for the outer list
	b.WriteByte('(') // mark for the series
	b.WriteByte('U')
	b.WriteByte(byte(len(name)))
	b.WriteString(name)
	b.WriteByte('(') // mark for the point tuple
	var ib [4]byte
	binary.LittleEndian.PutUint32(ib[:], ts)
	b.WriteByte('J')
	b.Write(ib[:])
	b.WriteByte('G')
	var fb [8]byte
	binary.BigEndian.PutUint64(fb[:], math.Float64bits(value))
	b.Write(fb[:])
	b.WriteByte('t') // (ts, value)
	b.WriteByte('t') // (name, (ts, value))
	b.WriteByte('l') // [series]
	b.WriteByte('.') // stop
	return b.Bytes()
}

func TestPickleRefusesWhilePaused(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 1)
	gate := newFakeGate()

	rcv, err := New("pickle://127.0.0.1:0", tags.DisabledTagConfig(),
		ParseThreads(1),
		WriteChan(writeChan),
		WithAdmission(gate),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer rcv.Stop()

	addr := rcv.(*Pickle).Addr()
	if addr == nil {
		t.Fatal("nil address")
	}

	ts := uint32(time.Now().Unix())

	conn, err := net.DialTimeout("tcp", addr.String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	conn.SetWriteDeadline(time.Now().Add(time.Second))
	if _, err = conn.Write(pickleFrame(picklePoint("a.b", ts, 1.5))); err != nil {
		conn.Close()
		t.Fatal(err)
	}
	b := recvWriteBuffer(t, writeChan, 2*time.Second)
	verifyIndexUploaded(t, bytes.NewReader(b.Bytes()), []reader.Point{
		{Path: "a.b", Value: 1.5, Timestamp: ts, Days: uint16(ts / 86400)},
	}, 0, uint32(time.Now().Unix()))
	b.Release()

	gate.Pause()

	conn.SetReadDeadline(time.Now().Add(2 * time.Second))
	buf := make([]byte, 16)
	if n, err := conn.Read(buf); err == nil {
		conn.Close()
		t.Fatalf("read on paused connection: got %d bytes, want EOF", n)
	}
	conn.Close()

	waitForRefused(t, addr, 3*time.Second)

	if v := statValue(t, rcv, "paused"); v != 1 {
		t.Fatalf("paused gauge: got %v, want 1", v)
	}

	gate.Resume()

	var conn2 net.Conn
	deadline := time.Now().Add(3 * time.Second)
	for {
		conn2, err = net.DialTimeout("tcp", addr.String(), time.Second)
		if err == nil {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("dial after resume: %v", err)
		}
		time.Sleep(20 * time.Millisecond)
	}
	defer conn2.Close()

	ts2 := ts + 1
	conn2.SetWriteDeadline(time.Now().Add(time.Second))
	if _, err = conn2.Write(pickleFrame(picklePoint("a.b", ts2, 2.5))); err != nil {
		t.Fatal(err)
	}
	b2 := recvWriteBuffer(t, writeChan, 2*time.Second)
	verifyIndexUploaded(t, bytes.NewReader(b2.Bytes()), []reader.Point{
		{Path: "a.b", Value: 2.5, Timestamp: ts2, Days: uint16(ts2 / 86400)},
	}, 0, uint32(time.Now().Unix()))
	b2.Release()
}

func TestUDPDropsWhilePaused(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 1)
	gate := newFakeGate()

	rcv, err := New("udp://127.0.0.1:0", tags.DisabledTagConfig(),
		ParseThreads(1),
		WriteChan(writeChan),
		WithAdmission(gate),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer rcv.Stop()

	addr := rcv.(*UDP).Addr()
	if addr == nil {
		t.Fatal("nil address")
	}

	conn, err := net.Dial("udp", addr.String())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	gate.Pause()

	ts := uint32(time.Now().Unix())
	if _, err = conn.Write([]byte(fmt.Sprintf("a.b 1.5 %d\n", ts))); err != nil {
		t.Fatal(err)
	}

	select {
	case b := <-writeChan:
		b.Release()
		t.Fatal("datagram must be dropped while paused")
	case <-time.After(200 * time.Millisecond):
	}

	deadline := time.Now().Add(2 * time.Second)
	for {
		if v := statValue(t, rcv, "rejected"); v == 1 {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("rejected counter: got %v, want 1", statValue(t, rcv, "rejected"))
		}
		time.Sleep(20 * time.Millisecond)
	}

	gate.Resume()

	// After resume datagrams must be delivered again.
	ts2 := ts + 1
	deadline = time.Now().Add(3 * time.Second)
	for {
		select {
		case b := <-writeChan:
			b.Release()
			return
		case <-time.After(100 * time.Millisecond):
			if _, err = conn.Write([]byte(fmt.Sprintf("a.b 2.5 %d\n", ts2))); err != nil {
				t.Fatal(err)
			}
		}
		if time.Now().After(deadline) {
			t.Fatal("datagram not delivered after resume")
		}
	}
}

func TestAcceptBackoff(t *testing.T) {
	if d := nextAcceptDelay(0); d != 5*time.Millisecond {
		t.Fatalf("nextAcceptDelay(0) = %v, want 5ms", d)
	}
	prev := 5 * time.Millisecond
	for i := 0; i < 10; i++ {
		next := nextAcceptDelay(prev)
		if next != prev*2 && next != time.Second {
			t.Fatalf("nextAcceptDelay(%v) = %v, want doubling or the 1s cap", prev, next)
		}
		if next > time.Second {
			t.Fatalf("nextAcceptDelay(%v) = %v, want capped at 1s", prev, next)
		}
		prev = next
	}
	if d := nextAcceptDelay(10 * time.Minute); d != time.Second {
		t.Fatalf("nextAcceptDelay(10m) = %v, want 1s", d)
	}
}
