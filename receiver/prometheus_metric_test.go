package receiver

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
)

// Label ordering must not be superlinear in a label count the client picks.
//
// The cost is measured as the parse of one series that arrives with its labels
// out of order, divided by the parse of the same series arriving already
// ordered. That isolates the ordering step: both bodies carry identical byte
// volume, so the ratio cancels machine speed, allocator behaviour and cache
// sizes instead of inheriting them.
//
// A cross-size ratio (20k labels against 5k, say) was measured first and
// rejected: the parse alone is already 12x for 4x the labels on a loaded
// machine because of GC scanning and cache misses on the label slice, so the
// fixed curve and the quadratic curve (16x) could not be separated reliably.
// Ordering the same series costs about 1.1x a pre-ordered one once it sorts,
// against roughly 500x while it selected pairs.
const promLabelSortMaxOrderingRatio = 10.0

const (
	// promLabelSortLabelCount is large enough that the ordering step dominates
	// at quadratic cost and stays measurable at O(n log n).
	promLabelSortLabelCount = 20000

	// promLabelSortIterations bounds the sample: the parse is short, and the
	// fastest of a few runs discards scheduling noise.
	promLabelSortIterations = 7
)

// promLabelField encodes b as one length-delimited protobuf field.
func promLabelField(tag byte, b []byte) []byte {
	out := []byte{tag}
	l := len(b)
	for l >= 0x80 {
		out = append(out, byte(l)|0x80)
		l >>= 7
	}
	out = append(out, byte(l))
	return append(out, b...)
}

// promLabelMessage encodes one prometheus.Label with a plain name and value.
func promLabelMessage(name, value []byte) []byte {
	return append(promLabelField(0x0a, name), promLabelField(0x12, value)...)
}

// promLabelSeriesBody returns the body of one prometheus.TimeSeries with
// __name__ plus n further labels, names descending or ascending.
func promLabelSeriesBody(n int, descending bool) []byte {
	body := promLabelField(0x0a, promLabelMessage([]byte("__name__"), []byte("m")))
	for i := 1; i <= n; i++ {
		name := i
		if descending {
			name = n + 1 - i
		}
		body = append(body, promLabelField(0x0a, promLabelMessage([]byte(fmt.Sprintf("%07d", name)), []byte("v")))...)
	}
	return body
}

// promLabelParseBest returns the fastest of iterations parses of one series
// body.
func promLabelParseOnce(t *testing.T, body []byte) time.Duration {
	t.Helper()

	mb := newPrometheusMetricBuffer()
	start := time.Now()
	if _, _, err := mb.timeSeries(context.Background(), body); err != nil {
		t.Fatalf("timeSeries: %v", err)
	}
	return time.Since(start)
}

func TestPromLabelSortLinear(t *testing.T) {
	// Descending names force the ordering step; ascending ones skip it. The
	// two measurements are interleaved inside every iteration so sustained
	// machine-state drift (GC epoch, scheduler, noisy neighbours) is not
	// attributed to the sort: measured in blocks, a loaded box produced a
	// false 5.2x with the correct code, interleaved 0.8-1.5x under the same
	// load. The limit stays far below the quadratic signal (~470x).
	var bestOut, bestIn time.Duration
	for i := 0; i < promLabelSortIterations; i++ {
		out := promLabelParseOnce(t, promLabelSeriesBody(promLabelSortLabelCount, true))
		in := promLabelParseOnce(t, promLabelSeriesBody(promLabelSortLabelCount, false))
		if bestOut == 0 || out < bestOut {
			bestOut = out
		}
		if bestIn == 0 || in < bestIn {
			bestIn = in
		}
	}
	outOfOrder, inOrder := bestOut, bestIn

	// the timer floor: below it the ratio measures the clock, not the sort
	if inOrder < 100*time.Microsecond {
		t.Skipf("parse time %v below a meaningful floor", inOrder)
	}

	ratio := float64(outOfOrder) / float64(inOrder)
	t.Logf("labels=%d out-of-order=%v already-ordered=%v ratio=%.2f",
		promLabelSortLabelCount, outOfOrder, inOrder, ratio)

	if ratio > promLabelSortMaxOrderingRatio {
		t.Fatalf("ordering %d labels cost %.2fx a pre-ordered series (limit %.1fx): the label sort is superlinear",
			promLabelSortLabelCount, ratio, promLabelSortMaxOrderingRatio)
	}
}

// TestPromLabelSortOrder pins the ordering the fast path produces: __name__
// first and then the remaining labels by name, which is what the dead slow
// path builds with tags.Prometheus. Both bodies must produce the same series,
// so the ordering step cannot depend on the order the labels arrive in.
func TestPromLabelSortOrder(t *testing.T) {
	const n = 1024

	var first []string
	for _, descending := range []bool{true, false} {
		mb := newPrometheusMetricBuffer()
		metric, _, err := mb.timeSeries(context.Background(), promLabelSeriesBody(n, descending))
		if err != nil {
			t.Fatalf("timeSeries (descending=%v): %v", descending, err)
		}

		if len(metric) != 1+2*n {
			t.Fatalf("metric parts (descending=%v): got %d, want %d", descending, len(metric), 1+2*n)
		}
		if metric[0] != "m" {
			t.Fatalf("metric name (descending=%v): got %q, want %q", descending, metric[0], "m")
		}
		for i := 1; i < n; i++ {
			if prev, cur := metric[1+2*(i-1)], metric[1+2*i]; prev >= cur {
				t.Fatalf("labels are not sorted by name (descending=%v): %q at %d is not before %q at %d",
					descending, prev, i-1, cur, i)
			}
		}

		if first == nil {
			first = metric
			continue
		}
		for i := range first {
			if first[i] != metric[i] {
				t.Fatalf("label order depends on arrival order: part %d is %q, want %q", i, metric[i], first[i])
			}
		}
	}
}

// TestPromLabelWalkCancelled pins that the label walk observes its context: a
// cancelled request must stop parsing instead of burning a core for a client
// that is already gone, and unpackFast must pass that error on.
func TestPromLabelWalkCancelled(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()

	if _, _, err := newPrometheusMetricBuffer().timeSeries(ctx, promLabelSeriesBody(4096, true)); !errors.Is(err, context.Canceled) {
		t.Fatalf("timeSeries with a cancelled context: got %v, want context.Canceled", err)
	}

	rcv := &PrometheusRemoteWrite{}
	rcv.writeChan = make(chan *RowBinary.WriteBuffer, 1024)

	body := promLabelField(0x0a, promLabelSeriesBody(4096, true))
	if err := rcv.unpackFast(ctx, body); !errors.Is(err, context.Canceled) {
		t.Fatalf("unpackFast with a cancelled context: got %v, want context.Canceled", err)
	}
}

// TestPromLabelWalkCadence pins the cancellation cadence: a context cancelled
// after the first check still lets the walk run to the next multiple of
// labelContextCheckInterval labels, then aborts. With the interval mutated
// upward this fails, so the periodic contract cannot silently disappear.
func TestPromLabelWalkCadence(t *testing.T) {
	// enough labels to cross at least two check points
	if promLabelSortLabelCount < 2*labelContextCheckInterval {
		t.Fatalf("test body needs >= %d labels, have %d", 2*labelContextCheckInterval, promLabelSortLabelCount)
	}
	body := promLabelSeriesBody(promLabelSortLabelCount, false)

	// a context whose Err() reads nil on the first check (labelIndex 0) and
	// context.Canceled afterwards: the walk must run to the NEXT check point
	// (labelContextCheckInterval labels later) and abort there. If the
	// interval is mutated upward beyond the body size, no second check
	// happens and timeSeries returns nil — the test fails.
	ctx := &cadenceContext{parent: context.Background()}
	var mb prometheusMetricBuffer
	_, _, err := mb.timeSeries(ctx, body)
	if err == nil {
		t.Fatal("timeSeries with a mid-walk cancelled context returned nil")
	}
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("timeSeries error = %v, want context.Canceled", err)
	}
}

// cadenceContext reports a healthy context on the first Err() probe and a
// cancelled one on every later probe, pinning the walk's check cadence.
type cadenceContext struct {
	parent context.Context
	probed bool
}

func (c *cadenceContext) Deadline() (time.Time, bool) { return c.parent.Deadline() }
func (c *cadenceContext) Done() <-chan struct{}       { return c.parent.Done() }
func (c *cadenceContext) Err() error {
	if !c.probed {
		c.probed = true
		return nil
	}
	return context.Canceled
}
func (c *cadenceContext) Value(key any) any { return c.parent.Value(key) }

// TestPromLabelWalkCancelledEmptyLabels pins that the check cadence counts every
// Label message seen, not only the accepted ones: a valid __name__ followed by
// many empty Label messages leaves the accepted count at 1, and the walk must
// still observe a cancellation after the first check.
func TestPromLabelWalkCancelledEmptyLabels(t *testing.T) {
	body := promLabelField(0x0a, promLabelMessage([]byte("__name__"), []byte("m")))
	empty := promLabelField(0x0a, nil)
	for i := 0; i < 4*labelContextCheckInterval; i++ {
		body = append(body, empty...)
	}

	ctx := &cadenceContext{parent: context.Background()}
	mb := newPrometheusMetricBuffer()
	if _, _, err := mb.timeSeries(ctx, body); !errors.Is(err, context.Canceled) {
		t.Fatalf("timeSeries with empty labels and a cancelled context: got %v, want context.Canceled", err)
	}
}
