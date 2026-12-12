package receiver

import (
	"context"
	"fmt"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/lomik/carbon-clickhouse/grpc"
	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/tags"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
)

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

// TestStoreSyncAllDropped pins the confirm accounting of GRPC.doStore. When a
// drop rule discards every point of a request, the trailing write buffer is
// empty: it is returned to the pool instead of being queued on writeChan, so
// the writer never sees it and never confirms it. StoreSync waits for the
// confirmations of the buffers it handed over, so that buffer's increment must
// be released on the disposal path, otherwise the handler blocks in wg.Wait
// forever - the request context deadline does not release it.
func TestStoreSyncAllDropped(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 16)
	stopped := make(chan struct{})
	defer close(stopped)

	// Writer stand-in: confirms and releases every buffer it receives, exactly
	// as writer.write does for a confirm-required buffer.
	var received int64
	go func() {
		for {
			select {
			case wb := <-writeChan:
				atomic.AddInt64(&received, 1)
				if wb.ConfirmRequired() {
					wb.Confirm()
				}
				wb.Release()
			case <-stopped:
				return
			}
		}
	}()

	g := &GRPC{}
	g.Init(zap.NewNop(), tags.DisabledTagConfig(), WriteChan(writeChan), DropFuture(60))
	if err := g.StartFunc(func() error { return nil }); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(g.Stop)

	// One point an hour in the future: DropFuture(60) discards it.
	future := uint32(time.Now().Unix()) + 3600
	payload := func() *pb.Payload {
		return &pb.Payload{
			Metrics: []*pb.Metric{
				{Metric: "a.b", Points: []*pb.Point{{Timestamp: future, Value: 1}}},
			},
		}
	}

	// Store takes the unconfirmed path and returns on the same input, so the
	// two methods must not diverge.
	if _, err := g.Store(context.Background(), payload()); err != nil {
		t.Fatalf("Store: %v", err)
	}

	// StoreSync must return at once: there is nothing to write, hence nothing
	// to wait for.
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()

	done := make(chan error, 1)
	go func() {
		_, err := g.StoreSync(ctx, payload())
		done <- err
	}()

	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("StoreSync: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("StoreSync did not return within 5s: the confirm of the disposed empty buffer was never released")
	}

	// The payload really was dropped whole: two points (Store + StoreSync), no
	// buffer queued.
	if v := statValue(t, g, "futureDropped"); v != 2 {
		t.Fatalf("futureDropped: got %v, want 2", v)
	}
	if n := atomic.LoadInt64(&received); n != 0 {
		t.Fatalf("buffers queued on writeChan: got %d, want 0", n)
	}
}

// doStoreGoroutines counts the request handlers currently inside doStore: they
// are the handlers parked on the unbuffered writeChan hand-off, each holding
// its checked-out WriteBuffer, plus the few in decode/validation. It is the
// server-side concurrency gauge the stream cap is supposed to bound.
func doStoreGoroutines() int {
	buf := make([]byte, 8<<20)
	n := runtime.Stack(buf, true)
	return strings.Count(string(buf[:n]), "receiver.(*GRPC).doStore(")
}

// grpcBufferGate is the writeChan drainer of the retention tests. While gated
// it takes one buffer and holds it (never draining the rest), so every other
// in-flight handler parks in the send with its buffer pinned - the state the
// single lagging writer produces in production.
type grpcBufferGate struct {
	mu       sync.Mutex
	held     int // buffers received and not released yet
	gate     chan struct{}
	openOnce sync.Once
}

func (g *grpcBufferGate) count() int {
	g.mu.Lock()
	defer g.mu.Unlock()
	return g.held
}

// hold starts gating: the drainer takes the next buffer and waits.
func (g *grpcBufferGate) hold() {
	g.mu.Lock()
	g.gate = make(chan struct{})
	g.mu.Unlock()
}

// open releases every held buffer. It is safe to call more than once.
func (g *grpcBufferGate) open() {
	g.mu.Lock()
	gate := g.gate
	g.mu.Unlock()
	if gate == nil {
		return
	}
	g.openOnce.Do(func() { close(gate) })
}

func (g *grpcBufferGate) drain(ctx context.Context, writeChan chan *RowBinary.WriteBuffer) {
	for {
		select {
		case b := <-writeChan:
			g.mu.Lock()
			g.held++
			gate := g.gate
			g.mu.Unlock()

			if gate != nil {
				select {
				case <-gate:
				case <-ctx.Done():
				}
			}

			g.mu.Lock()
			g.held--
			g.mu.Unlock()
			b.Release()
		case <-ctx.Done():
			return
		}
	}
}

// waitSettled polls until the number of in-flight requests (handlers inside
// doStore plus the buffer the gated drainer holds) has been stable for quiet,
// or timeout expires.
func waitSettled(quiet, timeout time.Duration) (int, bool) {
	deadline := time.Now().Add(timeout)
	last := -1
	lastChange := time.Now()

	for {
		cur := doStoreGoroutines()

		switch {
		case cur != last:
			last = cur
			lastChange = time.Now()
		case cur > 0 && time.Since(lastChange) >= quiet:
			return cur, true
		}

		if time.Now().After(deadline) {
			return cur, false
		}
		time.Sleep(5 * time.Millisecond)
	}
}

// startGRPCTestReceiver starts a real GRPC listener on a free loopback port
// with a gated drainer on its writeChan. maxStreams == 0 leaves the receiver
// default in place.
func startGRPCTestReceiver(t *testing.T, maxStreams uint32, opts ...Option) (*GRPC, *grpcBufferGate) {
	t.Helper()

	writeChan := make(chan *RowBinary.WriteBuffer)

	writeOpts := make([]Option, 0, len(opts)+2)
	writeOpts = append(writeOpts, WriteChan(writeChan))
	if maxStreams > 0 {
		writeOpts = append(writeOpts, MaxConcurrentStreams(maxStreams))
	}
	writeOpts = append(writeOpts, opts...)

	g := &GRPC{}
	g.Init(zap.NewNop(), tags.DisabledTagConfig(), writeOpts...)

	addr, err := net.ResolveTCPAddr("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatalf("resolve test address: %v", err)
	}
	if err := g.Listen(addr); err != nil {
		t.Fatalf("grpc listen: %v", err)
	}

	gate := &grpcBufferGate{}

	drainCtx, cancelDrain := context.WithCancel(context.Background())
	drained := make(chan struct{})
	go func() {
		defer close(drained)
		gate.drain(drainCtx, writeChan)
	}()

	// Cleanups run last-in-first-out: the receiver (and with it every parked
	// handler) stops before the drainer is released.
	t.Cleanup(func() {
		cancelDrain()
		<-drained
	})
	t.Cleanup(g.Stop)

	return g, gate
}

func grpcTestPayload(name string, timestamp uint32) *pb.Payload {
	return &pb.Payload{
		Metrics: []*pb.Metric{
			{
				Metric: name,
				Points: []*pb.Point{
					{Timestamp: timestamp, Value: 1},
				},
			},
		},
	}
}

func grpcTestClient(t *testing.T, g *GRPC) pb.CarbonClient {
	t.Helper()

	// grpc 1.56 has no grpc.NewClient: dial eagerly so the returned client is
	// usable without a first-call connection race.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	conn, err := grpc.DialContext(ctx, g.Addr().String(),
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithBlock(),
	)
	if err != nil {
		t.Fatalf("grpc client: %v", err)
	}
	t.Cleanup(func() { _ = conn.Close() })

	return pb.NewCarbonClient(conn)
}

func storeWarmup(t *testing.T, client pb.CarbonClient, name string) {
	t.Helper()

	// The warm-up call completes before the gate closes and forces the
	// connection plus its SETTINGS exchange, so the burst below starts with
	// the peer already knowing the advertised stream limit.
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()

	if _, err := client.Store(ctx, grpcTestPayload(name, uint32(time.Now().Unix()))); err != nil {
		t.Fatalf("warm-up store: %v", err)
	}
}

// storeConcurrently fires calls concurrent Store RPCs and returns the error
// slice together with a wait function that blocks until every call returned.
func storeConcurrently(t *testing.T, client pb.CarbonClient, calls int, timeout time.Duration) ([]error, func()) {
	t.Helper()

	now := uint32(time.Now().Unix())
	errs := make([]error, calls)

	var wg sync.WaitGroup
	wg.Add(calls)
	for i := 0; i < calls; i++ {
		go func(i int) {
			defer wg.Done()

			ctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()

			_, errs[i] = client.Store(ctx, grpcTestPayload(fmt.Sprintf("stream.cap.%d.value", i), now))
		}(i)
	}

	return errs, wg.Wait
}

func grpcErrorCodes(errs []error) []string {
	codes := make([]string, 0, len(errs))
	for _, err := range errs {
		if err == nil {
			continue
		}
		if st, ok := status.FromError(err); ok {
			codes = append(codes, st.Code().String())
			continue
		}
		codes = append(codes, err.Error())
	}
	return codes
}

// TestGRPCConcurrentStreamCap pins that the gRPC receiver bounds the number of
// concurrent streams, and with it the number of half-megabyte write buffers a
// peer can pin.
//
// On the shape of the refusal: grpc-go refuses a stream over the limit with
// RST_STREAM(REFUSED_STREAM) (vendor/google.golang.org/grpc/internal/transport/
// http2_server.go), which the reference client maps to codes.Unavailable and
// transparently retries when it had not applied the advertised SETTINGS yet. A
// conforming client therefore queues excess calls locally instead of observing
// ResourceExhausted, so the bound is measured where it matters: concurrently
// in-flight requests on the server.
func TestGRPCConcurrentStreamCap(t *testing.T) {
	t.Run("configured cap", func(t *testing.T) {
		const (
			streamCap = 8
			calls     = 64
		)

		g, gate := startGRPCTestReceiver(t, streamCap, DropFuture(60))
		client := grpcTestClient(t, g)

		storeWarmup(t, client, "stream.cap.warmup.value")
		gate.hold()

		errs, waitCalls := storeConcurrently(t, client, calls, 120*time.Second)

		inflight, settled := waitSettled(200*time.Millisecond, 20*time.Second)
		if !settled {
			t.Fatalf("concurrency never settled: %d of %d concurrent calls are in flight", inflight, calls)
		}
		t.Logf("max-concurrent-streams=%d calls=%d in-flight-requests=%d (%d buffers held by the drainer)",
			streamCap, calls, inflight, gate.count())

		gate.open()
		waitCalls()

		if inflight > streamCap {
			t.Errorf("%d concurrent Store calls are in flight with max-concurrent-streams=%d: "+
				"the cap does not bound how many write buffers one peer pins", inflight, streamCap)
		}
		// the burst must actually exercise the limit, but the exact steady
		// state (cap-1 parked plus one held) is timing-sensitive on loaded CI
		if inflight < streamCap/2 {
			t.Errorf("only %d concurrent Store calls reached the writer, want about %d: "+
				"the burst did not exercise the stream limit", inflight, streamCap)
		}

		if codes := grpcErrorCodes(errs); len(codes) > 0 {
			t.Errorf("%d of %d concurrent Store calls failed once the drain was released: %v",
				len(codes), calls, codes)
		}
	})

	t.Run("default cap admits exactly 256 concurrent streams", func(t *testing.T) {
		const calls = 300 // more than the built-in default max-concurrent-streams

		g, gate := startGRPCTestReceiver(t, 0, DropFuture(60))
		client := grpcTestClient(t, g)

		storeWarmup(t, client, "stream.default.warmup.value")
		gate.hold()

		errs, waitCalls := storeConcurrently(t, client, calls, 120*time.Second)

		// Wait for the server to reach the cap, then check no handler beyond
		// it is admitted while the gate stays closed.
		const want = 256 // documented default; deliberately not the constant
		deadline := time.Now().Add(20 * time.Second)
		for doStoreGoroutines() < want && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		for end := time.Now().Add(300 * time.Millisecond); time.Now().Before(end); time.Sleep(5 * time.Millisecond) {
			if n := doStoreGoroutines(); n != want {
				t.Fatalf("%d handlers in flight with the gate closed, want exactly %d (default cap)", n, want)
			}
		}
		t.Logf("default max-concurrent-streams: %d of %d calls in flight (%d buffers held by the drainer)",
			want, calls, gate.count())

		gate.open()
		waitCalls()

		if codes := grpcErrorCodes(errs); len(codes) > 0 {
			t.Errorf("%d of %d concurrent Store calls failed once the drain was released: %v",
				len(codes), calls, codes)
		}
	})
}

// TestGRPCMaxConcurrentStreamsOption pins the option that carries the config
// value into the receiver: an application- or test-built GRPC must end up
// with the configured cap, and 0 must mean the built-in default, not
// "unlimited".
func TestGRPCMaxConcurrentStreamsOption(t *testing.T) {
	g := &GRPC{}
	g.Init(zap.NewNop(), tags.DisabledTagConfig(), MaxConcurrentStreams(8))
	if g.maxConcurrentStreams != 8 {
		t.Fatalf("maxConcurrentStreams = %d, want 8", g.maxConcurrentStreams)
	}

	g = &GRPC{}
	g.Init(zap.NewNop(), tags.DisabledTagConfig(), MaxConcurrentStreams(0))
	if g.maxConcurrentStreams != 0 {
		t.Fatalf("maxConcurrentStreams = %d, want 0 (default fallback at Listen)", g.maxConcurrentStreams)
	}
	maxStreams := g.effectiveMaxConcurrentStreams()
	if maxStreams != 256 {
		t.Fatalf("effective cap = %d, want 256", maxStreams)
	}
}
