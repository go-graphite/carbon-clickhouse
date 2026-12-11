package receiver

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	pb "github.com/lomik/carbon-clickhouse/grpc"
	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/tags"
	"go.uber.org/zap"
)

// grpcStat reads one counter off the receiver. Stat resets the counters it
// reports, so it must be called once per assertion.
func grpcStat(g *GRPC, name string) float64 {
	var v float64
	g.Stat(func(metric string, value float64) {
		if metric == name {
			v = value
		}
	})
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
	if v := grpcStat(g, "futureDropped"); v != 2 {
		t.Fatalf("futureDropped: got %v, want 2", v)
	}
	if n := atomic.LoadInt64(&received); n != 0 {
		t.Fatalf("buffers queued on writeChan: got %d, want 0", n)
	}
}
