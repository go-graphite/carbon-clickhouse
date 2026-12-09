package receiver

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/golang/snappy"
	pb "github.com/lomik/carbon-clickhouse/grpc"
	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/RowBinary/reader"
	"github.com/lomik/carbon-clickhouse/helper/tags"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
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

// flippingGate wraps a fakeGate and flips the state inside its own Changed()
// method: the 1st call pauses, the 2nd call resumes, before returning the
// current channel; no other flips ever. A receiver that misses either flip —
// because it reads the state before taking the Changed() channel, or re-arms
// the wait behind a timer — blocks in a wait that never returns and can no
// longer serve. The test never calls Pause/Resume explicitly.
type flippingGate struct {
	fakeGate

	mu    sync.Mutex
	calls int
}

func newFlippingGate() *flippingGate {
	g := &flippingGate{}
	g.accepting.Store(true)
	g.changed = make(chan struct{})
	return g
}

func (g *flippingGate) Changed() <-chan struct{} {
	g.mu.Lock()
	g.calls++
	call := g.calls
	g.mu.Unlock()

	switch call {
	case 1:
		g.Pause()
	case 2:
		g.Resume()
	}

	return g.fakeGate.Changed()
}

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
		{Path: "a.b", Value: 1.5, Timestamp: ts, Days: RowBinary.TimestampToDays(ts)},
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
		{Path: "a.b", Value: 2.5, Timestamp: ts2, Days: RowBinary.TimestampToDays(ts2)},
	}, 0, uint32(time.Now().Unix()))
	b2.Release()
}

// TestGateFlipInsideChangedIsNotMissed pins the gate wait pattern: the gate
// flips to paused inside its 1st Changed() call and back inside its 2nd, and
// is never touched explicitly again. The receiver must re-derive the final
// accepting state from scratch and serve data with the paused gauge at 0.
func TestGateFlipInsideChangedIsNotMissed(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 1)
	gate := newFlippingGate()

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

	// The two flips happen inside the receiver's own Changed() calls, so the
	// listener may be closed and immediately re-bound while we try to serve
	// (a dial landing in that transient window gets RST). Retry the whole
	// attempt (dial + send + receive) for up to 5 s: an implementation that
	// missed a flip blocks in a wait that never returns and never serves,
	// so it fails here while this one converges once the flips are done.
	ts := uint32(time.Now().Unix())
	deadline := time.Now().Add(5 * time.Second)
	served := false
	var lastErr error
	for !served {
		var conn net.Conn
		conn, lastErr = net.DialTimeout("tcp", addr.String(), time.Second)
		if lastErr == nil {
			_, lastErr = fmt.Fprintf(conn, "a.b 1.5 %d\n", ts)
		}
		if lastErr == nil {
			select {
			case b := <-writeChan:
				verifyIndexUploaded(t, bytes.NewReader(b.Bytes()), []reader.Point{
					{Path: "a.b", Value: 1.5, Timestamp: ts, Days: RowBinary.TimestampToDays(ts)},
				}, 0, uint32(time.Now().Unix()))
				b.Release()
				served = true
				conn.Close()
				continue
			case <-time.After(min(250*time.Millisecond, time.Until(deadline))):
				// the connection may have been accepted by the listener that
				// was just closed: retry on a new one
				lastErr = errors.New("no data delivered")
			}
		}
		if conn != nil {
			conn.Close()
		}
		if time.Now().After(deadline) {
			t.Fatalf("receiver did not serve after flips inside Changed(): %v", lastErr)
		}
		time.Sleep(20 * time.Millisecond)
	}

	if v := statValue(t, rcv, "paused"); v != 0 {
		t.Fatalf("paused gauge: got %v, want 0", v)
	}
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
		{Path: "a.b", Value: 1.5, Timestamp: ts, Days: RowBinary.TimestampToDays(ts)},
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
		{Path: "a.b", Value: 2.5, Timestamp: ts2, Days: RowBinary.TimestampToDays(ts2)},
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

// bodyTracker is an io.Reader that records whether any Read call happened; it
// guards the "request body is not read while paused" requirement.
type bodyTracker struct {
	read atomic.Bool
}

func (b *bodyTracker) Read([]byte) (int, error) {
	b.read.Store(true)
	return 0, errors.New("request body read")
}

// grpcPayload is a minimal valid gRPC store payload.
func grpcPayload() *pb.Payload {
	return &pb.Payload{
		Metrics: []*pb.Metric{
			{
				Metric: "a.b",
				Points: []*pb.Point{
					{Timestamp: uint32(time.Now().Unix()), Value: 1.5},
				},
			},
		},
	}
}

func newGRPCForGate(t *testing.T, gate *fakeGate, writeChan chan *RowBinary.WriteBuffer) *GRPC {
	t.Helper()
	rcv, err := New("grpc://127.0.0.1:0", tags.DisabledTagConfig(),
		ParseThreads(1),
		WriteChan(writeChan),
		WithAdmission(gate),
	)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(rcv.Stop)
	return rcv.(*GRPC)
}

func TestPrometheusPaused503(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 1)
	gate := newFakeGate()

	rcv, err := New("prometheus://127.0.0.1:0", tags.DisabledTagConfig(),
		ParseThreads(1),
		WriteChan(writeChan),
		WithAdmission(gate),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer rcv.Stop()

	p := rcv.(*PrometheusRemoteWrite)

	// Paused: 503 with Retry-After: 30, and the body must not be read.
	gate.Pause()

	tracker := &bodyTracker{}
	w := httptest.NewRecorder()
	p.ServeHTTP(w, httptest.NewRequest("POST", "/", tracker))

	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("paused status: got %d, want 503", w.Code)
	}
	if v := w.Header().Get("Retry-After"); v != "30" {
		t.Fatalf("Retry-After: got %q, want 30", v)
	}
	if tracker.read.Load() {
		t.Fatal("request body was read while paused")
	}
	if v := statValue(t, rcv, "rejected"); v != 1 {
		t.Fatalf("rejected: got %v, want 1", v)
	}
	if v := statValue(t, rcv, "paused"); v != 1 {
		t.Fatalf("paused gauge: got %v, want 1", v)
	}

	// Resume: requests are served as before (empty snappy payload).
	gate.Resume()

	w = httptest.NewRecorder()
	p.ServeHTTP(w, httptest.NewRequest("POST", "/", bytes.NewReader(snappy.Encode(nil, nil))))
	if w.Code == http.StatusServiceUnavailable {
		t.Fatal("status after resume: got 503, want normal processing")
	}
	if v := statValue(t, rcv, "paused"); v != 0 {
		t.Fatalf("paused gauge after resume: got %v, want 0", v)
	}
}

func TestTelegrafPaused503(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 1)
	gate := newFakeGate()

	rcv, err := New("telegraf+http+json://127.0.0.1:0", tags.DisabledTagConfig(),
		ParseThreads(1),
		WriteChan(writeChan),
		WithAdmission(gate),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer rcv.Stop()

	tj := rcv.(*TelegrafHttpJson)

	// Paused: 503 with Retry-After: 30, and the body must not be read.
	gate.Pause()

	tracker := &bodyTracker{}
	w := httptest.NewRecorder()
	tj.ServeHTTP(w, httptest.NewRequest("POST", "/", tracker))

	if w.Code != http.StatusServiceUnavailable {
		t.Fatalf("paused status: got %d, want 503", w.Code)
	}
	if v := w.Header().Get("Retry-After"); v != "30" {
		t.Fatalf("Retry-After: got %q, want 30", v)
	}
	if tracker.read.Load() {
		t.Fatal("request body was read while paused")
	}
	if v := statValue(t, rcv, "rejected"); v != 1 {
		t.Fatalf("rejected: got %v, want 1", v)
	}
	if v := statValue(t, rcv, "paused"); v != 1 {
		t.Fatalf("paused gauge: got %v, want 1", v)
	}

	// Resume: requests are served as before (valid empty JSON payload).
	gate.Resume()

	w = httptest.NewRecorder()
	tj.ServeHTTP(w, httptest.NewRequest("POST", "/", bytes.NewReader([]byte(`{"metrics":[]}`))))
	if w.Code == http.StatusServiceUnavailable {
		t.Fatal("status after resume: got 503, want normal processing")
	}
	if v := statValue(t, rcv, "paused"); v != 0 {
		t.Fatalf("paused gauge after resume: got %v, want 0", v)
	}
}

func TestGRPCPausedUnavailable(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 1)
	gate := newFakeGate()

	g := newGRPCForGate(t, gate, writeChan)

	gate.Pause()

	_, err := g.Store(context.Background(), grpcPayload())
	if err == nil {
		t.Fatal("Store while paused: got nil error, want Unavailable")
	}
	if code := status.Code(err); code != codes.Unavailable {
		t.Fatalf("Store while paused: got code %v, want Unavailable", code)
	}
	if msg := status.Convert(err).Message(); msg != "carbon-clickhouse spool full" {
		t.Fatalf("Store while paused: got message %q, want %q", msg, "carbon-clickhouse spool full")
	}
	if v := statValue(t, g, "rejected"); v != 1 {
		t.Fatalf("rejected: got %v, want 1", v)
	}
	if v := statValue(t, g, "paused"); v != 1 {
		t.Fatalf("paused gauge: got %v, want 1", v)
	}
	select {
	case b := <-writeChan:
		b.Release()
		t.Fatal("paused Store must not queue a write buffer")
	default:
	}

	// Resume: Store works again.
	gate.Resume()

	if _, err = g.Store(context.Background(), grpcPayload()); err != nil {
		t.Fatalf("Store after resume: %v", err)
	}
	b := recvWriteBuffer(t, writeChan, 2*time.Second)
	b.Release()
}

func TestGRPCInFlightCompletesAcrossPause(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer)
	gate := newFakeGate()

	g := newGRPCForGate(t, gate, writeChan)

	// Reader goroutine plays the writer: it takes the buffer from writeChan,
	// waits until the test paused the gate, then confirms it - so the
	// StoreSync call is in flight across the pause.
	delivered := make(chan *RowBinary.WriteBuffer, 1)
	paused := make(chan struct{})
	go func() {
		b := <-writeChan
		delivered <- b
		<-paused
		b.Confirm()
	}()

	errChan := make(chan error, 1)
	go func() {
		_, err := g.StoreSync(context.Background(), grpcPayload())
		errChan <- err
	}()

	// Wait until the buffer is delivered: StoreSync has passed the gate check
	// by then. Now pause the gate.
	var b *RowBinary.WriteBuffer
	select {
	case b = <-delivered:
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for the in-flight buffer")
	}

	gate.Pause()
	close(paused)

	select {
	case err := <-errChan:
		if err != nil {
			t.Fatalf("in-flight StoreSync across pause: got %v, want nil", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("timeout waiting for the in-flight StoreSync to complete")
	}
	b.Release()

	// A new request while still paused is rejected with Unavailable. The call
	// runs in a goroutine because it must not block the test on failure.
	rejected := make(chan error, 1)
	go func() {
		_, err := g.StoreSync(context.Background(), grpcPayload())
		rejected <- err
	}()
	select {
	case err := <-rejected:
		if err == nil || status.Code(err) != codes.Unavailable {
			t.Fatalf("StoreSync while paused: got %v, want Unavailable", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("timeout: StoreSync while paused was not rejected")
	}
}
