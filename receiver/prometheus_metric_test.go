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

	"github.com/gogo/protobuf/proto"
	"github.com/golang/snappy"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/prompb"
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

// The escape cache. __name__ and every other unreserved label never enter it
// (urlQueryEscape returns those as they are), so what it holds is one escaped
// copy per percent-escaping label name and value seen in the request. It is
// created once per request and was never trimmed, so it grew with the body: the
// Task 10 review measured 285 001 entries / ~25 MB retained / ~57 MB churned for
// a 4 MiB decoded body of in-budget series, i.e. ~6x retained and ~14x churned
// per decoded byte, so ~390 MB / ~900 MB for the largest body the receiver
// accepts.
const (
	// promEscapeBodySeries and promEscapeBodyLabels size the hostile body:
	// promEscapeBodySeries*promEscapeBodyLabels = 225 000 distinct escaping
	// label values in a 4 MiB decoded body, every series inside the 256-label
	// and 64 KiB budgets, so nothing is rejected and the cache alone decides
	// the request's footprint.
	promEscapeBodySeries = 900
	promEscapeBodyLabels = 250

	// promEscapeAllocPerDecodedByte bounds what parsing that body may
	// allocate per decoded byte. Measured on this machine: 7.50 before the
	// trim, 3.49 after it (the residual is the one escaped copy per distinct
	// label, which no cache can avoid).
	promEscapeAllocPerDecodedByte = 5.0
)

// promEscapeSeriesBody returns the body of one TimeSeries whose label values
// all need percent-escaping and are unique to the (series, label) pair, plus
// one sample.
func promEscapeSeriesBody(series, labels int) []byte {
	body := promLabelField(0x0a, promLabelMessage([]byte("__name__"), []byte("m")))
	for i := 0; i < labels; i++ {
		body = append(body, promLabelField(0x0a, promLabelMessage(
			[]byte(fmt.Sprintf("k%d", i)),
			[]byte(fmt.Sprintf("%d/%d:x", series, i)), // '/' and ':' escape
		))...)
	}
	return append(body, promLabelSampleField(1, time.Now().UnixMilli())...)
}

// TestPromEscapeCacheBound pins that the per-request escape cache has a
// lifecycle: it is trimmed at an entry cap instead of growing with the body.
func TestPromEscapeCacheBound(t *testing.T) {
	// the documented defaults (README "Request limits" describes the family;
	// the cache caps are internal, so pin them here): a halved bound must
	// fail the suite, not just move the symbolic assertions along
	if maxPromQueryEscapeEntries != 64<<10 {
		t.Fatalf("maxPromQueryEscapeEntries = %d, want the pinned 64k", maxPromQueryEscapeEntries)
	}
	if maxPromQueryEscapeBytes != 8<<20 {
		t.Fatalf("maxPromQueryEscapeBytes = %d, want the pinned 8 MiB", maxPromQueryEscapeBytes)
	}

	if promEscapeBodySeries*promEscapeBodyLabels <= maxPromQueryEscapeEntries {
		t.Fatalf("fixture: %d distinct escaping values do not exceed the %d-entry cap",
			promEscapeBodySeries*promEscapeBodyLabels, maxPromQueryEscapeEntries)
	}

	t.Run("entries-stay-under-cap", func(t *testing.T) {
		mb := newPrometheusMetricBuffer()
		worst := 0
		for i := 0; i < promEscapeBodySeries; i++ {
			if _, _, err := mb.timeSeries(context.Background(), promEscapeSeriesBody(i, promEscapeBodyLabels)); err != nil {
				t.Fatalf("series %d: %v", i, err)
			}
			if n := len(mb.queryEscape); n > worst {
				worst = n
			}
			if worst > maxPromQueryEscapeEntries {
				t.Fatalf("after series %d the escape cache holds %d entries, limit %d",
					i, worst, maxPromQueryEscapeEntries)
			}
		}
		// the cap must be reached, not sidestepped: a cache that stops
		// caching would also stay under the cap but pays escaping for every
		// repeated label of the request. The peak is pinned above 3/4 of
		// the cap so a trim fired at half the cap fails the suite instead
		// of silently halving the bound.
		if worst < maxPromQueryEscapeEntries/2 {
			t.Fatalf("escape cache peaked at %d entries, want about %d: the cache is not being used",
				worst, maxPromQueryEscapeEntries)
		}
		if worst <= maxPromQueryEscapeEntries*3/4 {
			t.Fatalf("escape cache peaked at %d entries, want above %d: the trim fires too early",
				worst, maxPromQueryEscapeEntries*3/4)
		}
		t.Logf("%d distinct escaping values parsed, cache peaked at %d entries",
			promEscapeBodySeries*promEscapeBodyLabels, worst)
	})

	t.Run("trim-keeps-escapes-correct", func(t *testing.T) {
		// a value escaped before a trim is escaped again afterwards, not
		// returned raw or empty
		mb := newPrometheusMetricBuffer()
		first := []byte("0/0:x")
		want := url.QueryEscape(string(first))
		if got := mb.urlQueryEscape(first); got != want {
			t.Fatalf("urlQueryEscape(%q) = %q, want %q", first, got, want)
		}

		// one entry over the cap, with values that do not collide with first
		for i := 0; i < maxPromQueryEscapeEntries+1; i++ {
			mb.urlQueryEscape([]byte(fmt.Sprintf("t%d/%d:y", i, i)))
		}
		if n := len(mb.queryEscape); n > maxPromQueryEscapeEntries {
			t.Fatalf("after %d distinct values the cache holds %d entries, limit %d",
				maxPromQueryEscapeEntries, n, maxPromQueryEscapeEntries)
		}
		if got := mb.urlQueryEscape(first); got != want {
			t.Fatalf("urlQueryEscape(%q) after a trim = %q, want %q", first, got, want)
		}
	})

	t.Run("alloc-proportional-to-body", func(t *testing.T) {
		// the fixture is built before the measurement so only the parse is
		// charged
		bodies := make([][]byte, promEscapeBodySeries)
		decoded := 0
		for i := range bodies {
			bodies[i] = promEscapeSeriesBody(i, promEscapeBodyLabels)
			decoded += len(bodies[i])
		}

		mb := newPrometheusMetricBuffer()
		runtime.GC()
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		for _, b := range bodies {
			if _, _, err := mb.timeSeries(context.Background(), b); err != nil {
				t.Fatalf("timeSeries: %v", err)
			}
		}
		runtime.ReadMemStats(&after)

		alloc := int64(after.TotalAlloc) - int64(before.TotalAlloc)
		perDecoded := float64(alloc) / float64(decoded)
		t.Logf("%d decoded bytes allocated %d bytes, %.2f per decoded byte (limit %.2f)",
			decoded, alloc, perDecoded, promEscapeAllocPerDecodedByte)
		if perDecoded > promEscapeAllocPerDecodedByte {
			t.Fatalf("parsing %d decoded bytes allocated %d bytes (%.2f per decoded byte, limit %.2f): "+
				"the escape cache is not bounded",
				decoded, alloc, perDecoded, promEscapeAllocPerDecodedByte)
		}
	})

	t.Run("byte-shaped-values-trim", func(t *testing.T) {
		// The count cap alone misses the byte-shaped body: a few series,
		// each inside both label budgets, carrying one large distinct
		// escaping value. Every '/' escapes to %2F, so one cache entry
		// costs len(raw)+len(escaped) = 4x its raw size, and ~100 values
		// reach the 8 MiB byte cap while the entry count stays three
		// orders of magnitude below the count cap: only the byte cap can
		// trim this body.
		const (
			byteShapeSeries = 130
			byteShapeRawLen = 21000 // 20 996 '/' + a unique unescaped suffix
		)
		// escaped value + "k" + the __name__ pair must fit the label budget
		if 3*(byteShapeRawLen-4)+4+1+9 > maxPromLabelBytesPerSeries {
			t.Fatalf("fixture: series exceeds the %d label byte budget", maxPromLabelBytesPerSeries)
		}
		if byteShapeSeries*4*byteShapeRawLen <= maxPromQueryEscapeBytes {
			t.Fatalf("fixture: %d series do not reach the %d byte cap",
				byteShapeSeries, maxPromQueryEscapeBytes)
		}

		body := func(i int) []byte {
			value := append(bytes.Repeat([]byte("/"), byteShapeRawLen-4), []byte(fmt.Sprintf("%04d", i))...)
			b := promLabelField(0x0a, promLabelMessage([]byte("__name__"), []byte("m")))
			b = append(b, promLabelField(0x0a, promLabelMessage([]byte("k"), value))...)
			return append(b, promLabelSampleField(1, time.Now().UnixMilli())...)
		}

		mb := newPrometheusMetricBuffer()
		peakBytes, peakEntries, sawTrim := 0, 0, false
		prevBytes := 0
		for i := 0; i < byteShapeSeries; i++ {
			if _, _, err := mb.timeSeries(context.Background(), body(i)); err != nil {
				t.Fatalf("series %d: %v", i, err)
			}
			if mb.escapeBytes > maxPromQueryEscapeBytes {
				t.Fatalf("after series %d the escape cache retains %d bytes, limit %d",
					i, mb.escapeBytes, maxPromQueryEscapeBytes)
			}
			if mb.escapeBytes < prevBytes {
				sawTrim = true
			}
			prevBytes = mb.escapeBytes
			if mb.escapeBytes > peakBytes {
				peakBytes = mb.escapeBytes
			}
			if n := len(mb.queryEscape); n > peakEntries {
				peakEntries = n
			}

			// a second parse of the same series must be all cache hits:
			// neither the entry count nor the byte count moves
			afterBytes, afterEntries := mb.escapeBytes, len(mb.queryEscape)
			if _, _, err := mb.timeSeries(context.Background(), body(i)); err != nil {
				t.Fatalf("series %d re-parse: %v", i, err)
			}
			if mb.escapeBytes != afterBytes || len(mb.queryEscape) != afterEntries {
				t.Fatalf("series %d re-parse changed the cache: %d entries / %d bytes before, %d / %d after",
					i, afterEntries, afterBytes, len(mb.queryEscape), mb.escapeBytes)
			}
		}
		if !sawTrim {
			t.Fatalf("no trim fired while parsing %d series of %d escaping bytes each",
				byteShapeSeries, 4*byteShapeRawLen)
		}
		// pinned above 3/4 of the cap: a trim at half the bound fails here
		if peakBytes <= maxPromQueryEscapeBytes*3/4 {
			t.Fatalf("escape cache peaked at %d bytes, want above %d: the trim fires too early",
				peakBytes, maxPromQueryEscapeBytes*3/4)
		}
		// the byte cap, not the count cap, is what trims this body
		if peakEntries >= maxPromQueryEscapeEntries/64 {
			t.Fatalf("escape cache peaked at %d entries, want far below %d for a byte-shaped body",
				peakEntries, maxPromQueryEscapeEntries/64)
		}
	})
}

// promSampleSeriesBody returns the body of one TimeSeries carrying __name__ and
// samples samples of the given value.
func promSampleSeriesBody(samples int, value float64) []byte {
	body := promLabelField(0x0a, promLabelMessage([]byte("__name__"), []byte("m")))
	ts := time.Now().UnixMilli()
	for i := 0; i < samples; i++ {
		body = append(body, promLabelSampleField(value, ts)...)
	}
	return body
}

// TestPromSamplesPerSeriesBudget pins that one TimeSeries cannot multiply its
// (now capped) label set into an unbounded spool write: every sample rewrites
// the whole key, so the review's 64 KiB-label series with 20 000 samples spooled
// 1.3 GB from a 426 KiB body (3 080x). The cap matches remote-write's default
// max_samples_per_send, which is what a real client sends per request.
func TestPromSamplesPerSeriesBudget(t *testing.T) {
	if maxPromSamplesPerSeries != 2000 {
		t.Fatalf("maxPromSamplesPerSeries = %d, want remote-write's default max_samples_per_send (2000)",
			maxPromSamplesPerSeries)
	}

	cases := []struct {
		name    string
		samples int
		value   float64
		status  int
		spool   bool
	}{
		{name: "samples-at-limit", samples: maxPromSamplesPerSeries, value: 1, status: http.StatusOK, spool: true},
		{name: "samples-over-limit", samples: maxPromSamplesPerSeries + 1, value: 1, status: http.StatusBadRequest},
		// a NaN sample is skipped downstream but still decoded, so the cap
		// counts it: NaNs cannot buy an unbounded sample walk
		{name: "nan-samples-at-limit", samples: maxPromSamplesPerSeries, value: math.NaN(), status: http.StatusOK},
		{name: "nan-samples-over-limit", samples: maxPromSamplesPerSeries + 1, value: math.NaN(), status: http.StatusBadRequest},
	}

	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			status, _, spooled := promLabelServeHTTP(t, promLabelField(0x0a, promSampleSeriesBody(c.samples, c.value)))
			if status != c.status {
				t.Fatalf("status = %d, want %d", status, c.status)
			}
			if c.spool && spooled == 0 {
				t.Fatal("spool buffers = 0, want at least 1")
			}
			if !c.spool && spooled != 0 {
				t.Fatalf("spool buffers = %d, want 0", spooled)
			}
		})
	}

	t.Run("per-series-not-per-request", func(t *testing.T) {
		// the cap is on one TimeSeries: a body of several series, each at the
		// limit, is a normal remote-write batch
		body := promLabelField(0x0a, promSampleSeriesBody(maxPromSamplesPerSeries, 1))
		body = append(body, promLabelField(0x0a, promSampleSeriesBody(maxPromSamplesPerSeries, 2))...)

		if status, _, spooled := promLabelServeHTTP(t, body); status != http.StatusOK || spooled == 0 {
			t.Fatalf("two series at the sample limit: status = %d, spool buffers = %d, want 200 and at least 1",
				status, spooled)
		}
	})

	t.Run("error-identity", func(t *testing.T) {
		// the sentinel is what the handler keys the 400 on
		rcv := &PrometheusRemoteWrite{}
		rcv.writeChan = make(chan *RowBinary.WriteBuffer, 1)
		body := promLabelField(0x0a, promSampleSeriesBody(maxPromSamplesPerSeries+1, 1))
		if err := rcv.unpackFast(context.Background(), body); !errors.Is(err, errSampleBudget) {
			t.Fatalf("over-limit samples: unpackFast error = %v, want errSampleBudget", err)
		}
	})
}

// promSpoolNameSeriesBody returns one TimeSeries whose __name__ is nameLen
// unreserved bytes (escaped 1:1, so it counts nameLen against the label byte
// budget) carrying samples samples of value.
func promSpoolNameSeriesBody(nameLen, samples int, value float64) []byte {
	body := promLabelField(0x0a, promLabelMessage([]byte("__name__"), bytes.Repeat([]byte("a"), nameLen)))
	ts := time.Now().UnixMilli()
	for i := 0; i < samples; i++ {
		body = append(body, promLabelSampleField(value, ts)...)
	}
	return body
}

// TestPromSpoolBudget pins the request-wide spool budget. The per-series caps
// alone leave their product unbounded: the Task 23 review measured a body of
// series at every cap spooling ~137 GiB from a 64 MiB request. Every sample
// is charged its series' whole key (name + every label) plus separators and
// the fixed point columns, before the NaN skip, mirroring
// WriteGraphitePointTagged (measured 1.0002x of the written bytes), so the
// all-NaN bodies below cross the 2 GiB budget while writing not one spool
// byte: the request is refused before the spool grows, which is the point of
// the budget.
func TestPromSpoolBudget(t *testing.T) {
	if maxPromSpoolBytesPerRequest != 2<<30 {
		t.Fatalf("maxPromSpoolBytesPerRequest = %d, want the documented 2 GiB",
			maxPromSpoolBytesPerRequest)
	}

	// the name-only hostile shape: the key IS the name, so the charge per
	// sample is name + separators-free overhead; 17 series stay below the
	// 2 GiB budget, 18 cross it
	perSample := 60000 + promSpoolPointOverhead
	if 17*2000*perSample >= maxPromSpoolBytesPerRequest {
		t.Fatalf("fixture: 17 series already reach the budget, trip point misplaced")
	}
	if 18*2000*perSample <= maxPromSpoolBytesPerRequest {
		t.Fatalf("fixture: 18 series do not reach the budget")
	}
	if 8+60000 > maxPromLabelBytesPerSeries {
		t.Fatalf("fixture: series name exceeds the %d label byte budget", maxPromLabelBytesPerSeries)
	}

	// eighteen series at every per-series cap: 2 000 samples of a 60 000-byte
	// name. NaN samples are charged but never written, so this body trips
	// the request budget with zero spool writes.
	hostile := promLabelField(0x0a, promSpoolNameSeriesBody(60000, 2000, math.NaN()))
	for i := 0; i < 17; i++ {
		hostile = append(hostile, promLabelField(0x0a, promSpoolNameSeriesBody(60000, 2000, math.NaN()))...)
	}

	// the wide-label hostile shape: a 1-byte __name__ whose key is almost
	// entirely labels. This is the shape the first review round missed:
	// charging the name only would account 33 of the ~65 000 bytes each
	// sample writes. rawLen of '/' escapes 1:3, so 8 labels cost
	// 8*(2+3*rawLen) + 9 escaped bytes of label budget.
	promSpoolWideBody := func(samples int, value float64) []byte {
		const rawLen = 2700 // 8*(2+8100)+9 = 64 825 <= 65 536
		if 8*(2+3*rawLen)+9 > maxPromLabelBytesPerSeries {
			panic("fixture exceeds the label byte budget")
		}
		b := promLabelField(0x0a, promLabelMessage([]byte("__name__"), []byte("m")))
		for i := 0; i < 8; i++ {
			b = append(b, promLabelField(0x0a, promLabelMessage(
				[]byte(fmt.Sprintf("k%d", i)), bytes.Repeat([]byte("/"), rawLen-1),
			))...)
		}
		ts := time.Now().UnixMilli()
		for i := 0; i < samples; i++ {
			b = append(b, promLabelSampleField(value, ts)...)
		}
		return b
	}

	t.Run("wide-labels-refused", func(t *testing.T) {
		// 20 wide series cross the budget at series ~17 even though the
		// name is 1 byte: the charge must cover the labels, not the name.
		// NaN samples again, so the refusal happens before any spool write.
		body := promLabelField(0x0a, promSpoolWideBody(2000, math.NaN()))
		for i := 0; i < 19; i++ {
			body = append(body, promLabelField(0x0a, promSpoolWideBody(2000, math.NaN()))...)
		}
		status, alloc, spooled := promLabelServeHTTP(t, body)
		if status != http.StatusBadRequest {
			t.Fatalf("wide-label body: status = %d, want %d (the charge does not cover the labels)",
				status, http.StatusBadRequest)
		}
		if spooled != 0 {
			t.Fatalf("spool buffers = %d, want 0: the budget must refuse before the spool grows", spooled)
		}
		if alloc > 16<<20 {
			t.Fatalf("refused body allocated %d bytes, want < %d", alloc, 16<<20)
		}
	})

	t.Run("wide-labels-legit", func(t *testing.T) {
		// a small wide-label batch is a legitimate remote-write shape and
		// must pass: 2 series x 200 samples of ~64 KiB keys charge ~26 MB,
		// far below the budget, and are spooled for real
		body := promLabelField(0x0a, promSpoolWideBody(200, 1))
		body = append(body, promLabelField(0x0a, promSpoolWideBody(200, 1))...)
		if status, _, spooled := promLabelServeHTTP(t, body); status != http.StatusOK || spooled == 0 {
			t.Fatalf("2 x 200-sample wide series: status = %d, spool buffers = %d, want 200 and at least 1",
				status, spooled)
		}
	})

	t.Run("all-caps-body-refused", func(t *testing.T) {
		status, alloc, spooled := promLabelServeHTTP(t, hostile)
		if status != http.StatusBadRequest {
			t.Fatalf("status = %d, want %d", status, http.StatusBadRequest)
		}
		if spooled != 0 {
			t.Fatalf("spool buffers = %d, want 0: the budget must refuse before the spool grows", spooled)
		}
		if alloc > 16<<20 {
			t.Fatalf("refused body allocated %d bytes, want < %d: the refusal is not early",
				alloc, 16<<20)
		}
	})

	t.Run("legit-batch-passes", func(t *testing.T) {
		// 100 series x 2 000 samples of a 1-byte name: a real dense batch,
		// ~6.6 MB charged, three orders of magnitude below the budget
		body := promLabelField(0x0a, promSampleSeriesBody(2000, 1))
		for i := 1; i < 100; i++ {
			body = append(body, promLabelField(0x0a, promSampleSeriesBody(2000, 1))...)
		}
		if status, _, spooled := promLabelServeHTTP(t, body); status != http.StatusOK || spooled == 0 {
			t.Fatalf("100 x 2 000-sample series: status = %d, spool buffers = %d, want 200 and at least 1",
				status, spooled)
		}
	})

	t.Run("error-identity", func(t *testing.T) {
		rcv := &PrometheusRemoteWrite{}
		rcv.writeChan = make(chan *RowBinary.WriteBuffer, 1)
		if err := rcv.unpackFast(context.Background(), hostile); !errors.Is(err, errSpoolBudget) {
			t.Fatalf("over-budget request: unpackFast error = %v, want errSpoolBudget", err)
		}
	})

	t.Run("unpackDefault-charged-too", func(t *testing.T) {
		// the slow path has no per-series sample cap, so one series with a
		// large metric and enough samples crosses the same budget. The
		// metric must stay below the 512 KiB write buffer (a larger name
		// is dropped by the writer, not spooled): 400 004 bytes of metric
		// plus 32 of overhead per sample crosses the 2 GiB budget at
		// sample ~5 369, having written ~2 GiB for real, so the channel
		// is drained while the request runs, the way the writer consumes
		// it in production.
		name := string(bytes.Repeat([]byte("a"), 400000))
		samples := make([]*prompb.Sample, 5400)
		ts := time.Now().UnixMilli()
		for i := range samples {
			samples[i] = &prompb.Sample{Value: 1, Timestamp: ts}
		}
		req := &prompb.WriteRequest{Timeseries: []*prompb.TimeSeries{{
			Labels: []*prompb.Label{
				{Name: "__name__", Value: "m"},
				{Name: "k", Value: name},
			},
			Samples: samples,
		}}}
		reqBuf, err := proto.Marshal(req)
		if err != nil {
			t.Fatal(err)
		}

		h := &PrometheusRemoteWrite{}
		h.writeChan = make(chan *RowBinary.WriteBuffer, 64)
		quit := make(chan struct{})
		released := make(chan int, 1)
		go func() {
			n := 0
			for {
				select {
				case wb := <-h.writeChan:
					wb.Release()
					n++
				case <-quit:
					released <- n
					return
				}
			}
		}()

		err = h.unpackDefault(context.Background(), reqBuf)
		close(quit)
		n := <-released
		if !errors.Is(err, errSpoolBudget) {
			t.Fatalf("unpackDefault error = %v, want errSpoolBudget", err)
		}
		// ~2 GiB of real writes before the trip: the charge tracks the
		// writes, it does not refuse a body that wrote nothing
		if n < 1000 {
			t.Fatalf("only %d write buffers consumed before the trip, want at least 1000", n)
		}
	})
}
