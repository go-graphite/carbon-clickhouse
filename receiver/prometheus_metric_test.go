package receiver

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"net/url"
	"runtime"
	"testing"
	"time"

	"github.com/golang/snappy"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/tags"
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

	mb := newPromLabelTestBuffer()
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
		mb := newPromLabelTestBuffer()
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
	mb := newPromLabelTestBuffer()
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

// newPromLabelTestBuffer returns a metric buffer with the per-series label
// budgets raised far above the production cap. The parse tests here measure
// series with tens of thousands of labels, which the receiver refuses from a
// client (TestPromLabelBudget pins that) but which the parse itself still has
// to handle in linear time.
func newPromLabelTestBuffer() *prometheusMetricBuffer {
	mb := newPrometheusMetricBuffer()
	mb.labelLimit = promLabelSortLabelCount + 1
	mb.labelBytesLimit = 1 << 30
	return mb
}

// promLabelSampleField encodes one prometheus.Sample as the sample field of a
// TimeSeries.
func promLabelSampleField(value float64, timestamp int64) []byte {
	var sample []byte
	var d [8]byte
	binary.LittleEndian.PutUint64(d[:], math.Float64bits(value))
	sample = append(sample, 0x09) // double value    = 1;
	sample = append(sample, d[:]...)
	sample = append(sample, 0x10) // int64 timestamp = 2;
	var v [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(v[:], uint64(timestamp))
	sample = append(sample, v[:n]...)
	return promLabelField(0x12, sample)
}

// promLabelEmptyLabelSeriesBody returns one TimeSeries carrying __name__ plus
// padCount minimal empty labels (6 decoded bytes each) and one sample: the
// shape the audit artifact measured at 70 bytes of heap per input byte.
func promLabelEmptyLabelSeriesBody(padCount int) []byte {
	content := promLabelField(0x0a, promLabelMessage([]byte("__name__"), []byte("audit.card")))
	// label{name:"", value:""} costs 6 bytes on the wire and is still counted
	empty := promLabelField(0x0a, promLabelMessage(nil, nil))
	for i := 0; i < padCount; i++ {
		content = append(content, empty...)
	}
	return append(content, promLabelSampleField(1, time.Now().UnixMilli())...)
}

// promLabelCountSeriesBody returns one TimeSeries carrying labels counted
// labels (__name__ included) and one sample.
func promLabelCountSeriesBody(labels int) []byte {
	return append(promLabelSeriesBody(labels-1, false), promLabelSampleField(1, time.Now().UnixMilli())...)
}

// promLabelEscapedSeriesBody returns one TimeSeries whose labels sum to exactly
// escapedBytes once percent-escaped, plus one sample. __name__ contributes 9
// escaped bytes ("__name__" and "m" are both unreserved) and the padding label
// one more for its value, so the name carries the rest.
func promLabelEscapedSeriesBody(escapedBytes int) []byte {
	content := promLabelField(0x0a, promLabelMessage([]byte("__name__"), []byte("m")))
	pad := escapedBytes - 9 - 1
	content = append(content, promLabelField(0x0a, promLabelMessage(bytes.Repeat([]byte("a"), pad), []byte("a")))...)
	return append(content, promLabelSampleField(1, time.Now().UnixMilli())...)
}

// promLabelExpandingSeriesBody builds a series whose labels' ESCAPED length is
// 3x their raw length: every byte of the label value is reserved-or-unsafe
// (0x01), so url.QueryEscape renders 3 bytes per input byte. The byte budget
// must charge the escaped representation, not the raw one — a budget that
// counts raw bytes admits 3x the intended stored size.
func promLabelExpandingSeriesBody(escapedBytes int) []byte {
	content := promLabelField(0x0a, promLabelMessage([]byte("__name__"), []byte("m")))
	// 6 raw bytes + "value" name + __name__ entry: escaped payload = 3*raw
	raw := (escapedBytes - 9 - len("value") - 1) / 3
	content = append(content, promLabelField(0x0a, promLabelMessage([]byte("value"), bytes.Repeat([]byte{0x01}, raw)))...)
	return append(content, promLabelSampleField(1, time.Now().UnixMilli())...)
}

// TestPromLabelByteBudgetCountsEscaped pins that the byte budget charges the
// escaped length: an escape-expanding series trips the budget at one third of
// the raw size, and escapedLen agrees with url.QueryEscape byte for byte.
func TestPromLabelByteBudgetCountsEscaped(t *testing.T) {
	// escapedLen mirrors url.QueryEscape exactly (checked over a table of
	// edge-case bytes plus a pseudo-random sweep)
	for _, b := range []byte{0x00, 0x01, 0x0a, 0x20, 0x21, 0x2f, 0x7e, 0x7f, 0x80, 0xff} {
		// string([]byte{b}) — NOT string(b), which would widen the byte to a rune
		if got, want := escapedLen([]byte{b}), len(url.QueryEscape(string([]byte{b}))); got != want {
			t.Fatalf("escapedLen(0x%02x) = %d, want %d", b, got, want)
		}
	}
	for i := 0; i < 1000; i++ {
		b := make([]byte, 1+i%64)
		for j := range b {
			b[j] = byte(rand.Uint32())
		}
		if got, want := escapedLen(b), len(url.QueryEscape(string(b))); got != want {
			t.Fatalf("escapedLen(% x) = %d, want %d", b, got, want)
		}
	}

	// the boundary is in ESCAPED bytes: a 3x-expanding series just under the
	// budget parses, one escaped byte over is refused
	if _, _, err := newPrometheusMetricBuffer().timeSeries(context.Background(),
		promLabelExpandingSeriesBody(maxPromLabelBytesPerSeries)); err != nil {
		t.Fatalf("series at the escaped budget: %v", err)
	}
	if _, _, err := newPrometheusMetricBuffer().timeSeries(context.Background(),
		promLabelExpandingSeriesBody(maxPromLabelBytesPerSeries+3)); !errors.Is(err, errLabelBudget) {
		t.Fatalf("series one escaped byte over the budget: %v, want errLabelBudget", err)
	}
}

// promLabelServeHTTP posts body to a prometheus remote-write receiver the way a
// client does, snappy-compressed, and reports the response status, the bytes
// allocated while serving it and the number of spool buffers it wrote.
func promLabelServeHTTP(t *testing.T, body []byte) (status int, alloc int64, spooled int) {
	t.Helper()

	writeChan := make(chan *RowBinary.WriteBuffer, 64)
	rcv, err := New("prometheus://127.0.0.1:0", tags.DisabledTagConfig(),
		WriteChan(writeChan),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer rcv.Stop()

	compressed := snappy.Encode(nil, body)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	w := httptest.NewRecorder()
	rcv.(*PrometheusRemoteWrite).ServeHTTP(w, httptest.NewRequest("POST", "/", bytes.NewReader(compressed)))
	runtime.ReadMemStats(&after)

	// Flush is a synchronous send, so everything the request wrote is already
	// on the channel.
	for drained := true; drained; {
		select {
		case b := <-writeChan:
			spooled++
			b.Release()
		default:
			drained = false
		}
	}

	return w.Code, int64(after.TotalAlloc) - int64(before.TotalAlloc), spooled
}

// The label budget. A TimeSeries carries as many labels, and as many label
// bytes, as the client declares; the audit measured 70 bytes of heap per
// decoded input byte because of it (prom-label-cardinality-growth-test.txt:
// 4 MiB decoded -> 310 MB, no plateau).
const (
	// promLabelAuditDecodedSize is the artifact's largest decoded body.
	promLabelAuditDecodedSize = 4 << 20

	// promLabelAuditAllocLimit bounds what such a body may cost once it is
	// rejected: the decoded buffer, the re-read copy of the compressed body and
	// the walk up to the cap, against 310 MB before the cap.
	promLabelAuditAllocLimit = 16 << 20
)

func TestPromLabelBudget(t *testing.T) {
	// the documented defaults, see README "Request limits"
	if maxPromLabelsPerSeries != 256 {
		t.Fatalf("maxPromLabelsPerSeries = %d, want the documented 256", maxPromLabelsPerSeries)
	}
	if maxPromLabelBytesPerSeries != 64<<10 {
		t.Fatalf("maxPromLabelBytesPerSeries = %d, want the documented 64 KiB", maxPromLabelBytesPerSeries)
	}

	// one TimeSeries either stays inside a budget and is accepted, or exceeds
	// it by a single label/byte and is a client error
	cases := []struct {
		name   string
		body   []byte
		status int
	}{
		{
			name:   "labels-at-limit",
			body:   promLabelField(0x0a, promLabelCountSeriesBody(maxPromLabelsPerSeries)),
			status: http.StatusOK,
		},
		{
			name:   "labels-over-limit",
			body:   promLabelField(0x0a, promLabelCountSeriesBody(maxPromLabelsPerSeries+1)),
			status: http.StatusBadRequest,
		},
		{
			name:   "label-bytes-at-limit",
			body:   promLabelField(0x0a, promLabelEscapedSeriesBody(maxPromLabelBytesPerSeries)),
			status: http.StatusOK,
		},
		{
			name:   "label-bytes-over-limit",
			body:   promLabelField(0x0a, promLabelEscapedSeriesBody(maxPromLabelBytesPerSeries+1)),
			status: http.StatusBadRequest,
		},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			status, _, spooled := promLabelServeHTTP(t, c.body)
			if status != c.status {
				t.Fatalf("status = %d, want %d", status, c.status)
			}
			wantSpooled := 0
			if c.status == http.StatusOK {
				wantSpooled = 1
			}
			if spooled != wantSpooled {
				t.Fatalf("spool buffers = %d, want %d", spooled, wantSpooled)
			}
		})
	}

	t.Run("error-identity", func(t *testing.T) {
		// the exported sentinel is what the handler keys the 400 on
		if _, _, err := newPrometheusMetricBuffer().timeSeries(context.Background(), promLabelSeriesBody(maxPromLabelsPerSeries, false)); !errors.Is(err, errLabelBudget) {
			t.Fatalf("over-limit labels: timeSeries error = %v, want errLabelBudget", err)
		}
		if _, _, err := newPrometheusMetricBuffer().timeSeries(context.Background(), promLabelEscapedSeriesBody(maxPromLabelBytesPerSeries+1)); !errors.Is(err, errLabelBudget) {
			t.Fatalf("over-limit label bytes: timeSeries error = %v, want errLabelBudget", err)
		}

		rcv := &PrometheusRemoteWrite{}
		rcv.writeChan = make(chan *RowBinary.WriteBuffer, 1)
		body := promLabelField(0x0a, promLabelSeriesBody(maxPromLabelsPerSeries, false))
		if err := rcv.unpackFast(context.Background(), body); !errors.Is(err, errLabelBudget) {
			t.Fatalf("over-limit labels: unpackFast error = %v, want errLabelBudget", err)
		}
	})

	t.Run("cancelled-before-cap", func(t *testing.T) {
		// a client that is already gone is not asked to fix its labels: the
		// context check precedes the budget, so nothing is walked or allocated
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		if _, _, err := newPrometheusMetricBuffer().timeSeries(ctx, promLabelSeriesBody(4*maxPromLabelsPerSeries, false)); !errors.Is(err, context.Canceled) {
			t.Fatalf("cancelled over-limit series: error = %v, want context.Canceled", err)
		}
	})

	t.Run("audit-body", func(t *testing.T) {
		// the audit artifact's body: one series of minimal empty labels, 4 MiB
		// decoded, which cost 310 MB and was accepted before the cap
		body := promLabelField(0x0a, promLabelEmptyLabelSeriesBody(promLabelAuditDecodedSize/6))
		if len(body) < promLabelAuditDecodedSize {
			t.Fatalf("audit body is %d bytes, want about %d", len(body), promLabelAuditDecodedSize)
		}

		status, alloc, spooled := promLabelServeHTTP(t, body)
		t.Logf("audit body: %d decoded bytes, status %d, allocated %d bytes", len(body), status, alloc)
		if status != http.StatusBadRequest {
			t.Fatalf("audit body status = %d, want 400", status)
		}
		if alloc > promLabelAuditAllocLimit {
			t.Fatalf("audit body allocated %d bytes, want < %d: the label budget must stop the walk early",
				alloc, promLabelAuditAllocLimit)
		}
		if spooled != 0 {
			t.Fatalf("audit body wrote %d spool buffers, want 0", spooled)
		}
	})
}
