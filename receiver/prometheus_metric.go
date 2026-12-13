package receiver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/url"
	"sort"

	"github.com/lomik/carbon-clickhouse/helper/pb"
)

type prometheusLabel struct {
	name  []byte
	value []byte
}

type prometheusMetricBuffer struct {
	labels      []prometheusLabel
	queryEscape map[string]string
	// escapeBytes is the retained size of queryEscape: one len(key) +
	// len(value) per entry, so the byte budget below can trim a cache whose
	// entries are few but large.
	escapeBytes int
	metric      []string // ["name", "key1", "value1", ...]
	metricUsed  int
	// labelsEncoded bytes.Buffer

	// labelLimit and labelBytesLimit override maxPromLabelsPerSeries and
	// maxPromLabelBytesPerSeries; zero selects the default. Tests that measure
	// the parse of a series above the production cap set them.
	labelLimit      int
	labelBytesLimit int
}

const (
	// maxPromLabelsPerSeries is the number of labels one TimeSeries may carry.
	// A real Prometheus series carries tens, not hundreds, so 256 leaves ample
	// room. The client picks the count and each counted label costs about 420
	// bytes of heap however few bytes declared it (a minimal empty label is 6
	// decoded bytes), so without the cap a bounded request body expands into an
	// unbounded per-request allocation.
	maxPromLabelsPerSeries = 256

	// maxPromLabelBytesPerSeries is the total size of the label names and
	// values of one TimeSeries after percent-escaping, which can triple a byte.
	// With the count cap it bounds the per-series representation to a small
	// multiple of the bytes the client actually sent.
	maxPromLabelBytesPerSeries = 64 << 10

	// maxPromQueryEscapeEntries caps the per-request escape cache by count.
	// One entry per distinct percent-escaping label name and value: a 4 MiB
	// body of in-budget series carried 225 000 of them, ~6 bytes of retained
	// heap per decoded byte and ~14 churned, so an uncached count turns the
	// 64 MiB decoded ceiling above into ~390 MB of live heap per request.
	// 64k entries leave room for every label a real series family repeats
	// (they number in the hundreds) and bound the cache at about 8 MB,
	// together with the byte cap below (measured 7.5 MB / 65 500 small
	// entries).
	maxPromQueryEscapeEntries = 64 << 10

	// maxPromQueryEscapeBytes caps the same cache by size. A count cap
	// alone misses the byte-shaped body: a few series, each inside the
	// label budgets, with large distinct escaping values plateaus at a few
	// thousand entries and retains ~4x the decoded bytes (~260 MiB at the
	// 64 MiB ceiling, measured) because every entry is a full label value.
	// A real series family repeats its labels, so it loses nothing to a
	// byte trim; a byte-shaped client pays recomputation like a count-
	// shaped one. The bound is the cache itself, not a multiple of the
	// request.
	maxPromQueryEscapeBytes = 8 << 20

	// maxPromSamplesPerSeries is the number of samples one TimeSeries may
	// carry. Every sample rewrites the whole label set into the spool, so
	// without the cap one series at the 64 KiB label budget with 20 000
	// samples spooled 1.3 GB from a 426 KiB request (3 080x). 2000 is
	// remote-write's default max_samples_per_send, i.e. what a real client
	// sends per series in one request.
	maxPromSamplesPerSeries = 2000

	// maxPromSpoolBytesPerRequest bounds what one request may write into the
	// spool: every sample rewrites its series' whole (label-capped) key, so
	// per-series caps alone still leave the request-level product - a 64 MiB
	// body of series at all the caps above spools ~137 GiB (measured). The
	// charge mirrors WriteGraphitePointTagged, so the bound is absolute: a
	// request cannot write more spool than this, whatever its shape. A
	// legitimate dense 64 MiB body spools 1.1x its decoded bytes with
	// 1-byte keys, 5.5x with 60-byte keys and 17x with 260-byte keys
	// (measured), i.e. up to ~1.1 GiB; 2 GiB covers that with margin while
	// cutting the all-caps attack by ~70x.
	maxPromSpoolBytesPerRequest = 2 << 30

	// promSpoolPointOverhead is charged per decoded sample on top of the
	// series' key bytes: the key's length prefix, the key/label separators
	// are charged separately per series, and the fixed columns of one
	// spooled point (value, timestamps, days, version: 18 bytes) plus slack.
	promSpoolPointOverhead = 32
)

// errLabelBudget is returned for a TimeSeries that carries more labels, or more
// label bytes, than maxPromLabelsPerSeries and maxPromLabelBytesPerSeries
// allow. It is a client error: the prometheus receiver answers HTTP 400 for it.
var errLabelBudget = errors.New("label budget exceeded")

// errSampleBudget is returned for a TimeSeries that carries more samples than
// maxPromSamplesPerSeries. Also a client error: HTTP 400.
var errSampleBudget = errors.New("sample budget exceeded")

// errSpoolBudget is returned when the samples of one request would write
// more than maxPromSpoolBytesPerRequest into the spool. Also a client error:
// HTTP 400.
var errSpoolBudget = errors.New("spool budget exceeded")

// budgets returns the label count and the escaped label byte budgets of one
// TimeSeries.
func (mb *prometheusMetricBuffer) budgets() (labelBudget, byteBudget int) {
	labelBudget, byteBudget = mb.labelLimit, mb.labelBytesLimit
	if labelBudget <= 0 {
		labelBudget = maxPromLabelsPerSeries
	}
	if byteBudget <= 0 {
		byteBudget = maxPromLabelBytesPerSeries
	}
	return labelBudget, byteBudget
}

func newPrometheusMetricBuffer() *prometheusMetricBuffer {
	return &prometheusMetricBuffer{
		labels:      make([]prometheusLabel, 16),
		queryEscape: make(map[string]string),
		metric:      make([]string, 128),
	}
}

func shouldEscapeByte(c byte) bool {
	// §2.3 Unreserved characters (alphanum)
	if 'A' <= c && c <= 'Z' || 'a' <= c && c <= 'z' || '0' <= c && c <= '9' {
		return false
	}

	switch c {
	case '-', '_', '.', '~': // §2.3 Unreserved characters (mark)
		return false
	}

	// Everything else must be escaped.
	return true
}

func shouldQueryEscape(b []byte) bool {
	for i := 0; i < len(b); i++ {
		if shouldEscapeByte(b[i]) {
			return true
		}
	}

	return false
}

// escapedLen returns the number of bytes url.QueryEscape would produce for b
// without allocating the escaped string: an unreserved byte stays one byte, a
// space becomes "+", and every other byte becomes "%XX".
func escapedLen(b []byte) int {
	n := 0
	for i := 0; i < len(b); i++ {
		if b[i] == ' ' {
			n++
		} else if shouldEscapeByte(b[i]) {
			n += 3
		} else {
			n++
		}
	}
	return n
}

func (mb *prometheusMetricBuffer) urlQueryEscape(b []byte) string {
	bs := unsafeString(b)
	if !shouldQueryEscape(b) {
		return bs
	}

	v, exists := mb.queryEscape[bs]
	if exists {
		return v
	}

	v = url.QueryEscape(bs)
	// Trim rather than grow with the request. The cache dedupes the labels a
	// series family repeats, and those stay far below the caps; a client
	// that sends more than maxPromQueryEscapeEntries distinct escaping
	// values, or more than maxPromQueryEscapeBytes of them, pays
	// recomputation, which is what an LRU would charge every hit in
	// allocated list nodes on this hot path. clear keeps the map's
	// buckets, so a trim allocates nothing and the next entries reuse
	// them.
	cost := len(bs) + len(v)
	if len(mb.queryEscape) >= maxPromQueryEscapeEntries || mb.escapeBytes+cost > maxPromQueryEscapeBytes {
		clear(mb.queryEscape)
		mb.escapeBytes = 0
	}
	mb.queryEscape[bs] = v
	mb.escapeBytes += cost
	return v
}

// labelContextCheckInterval is how many labels are parsed between two checks of
// the request context: often enough that a client which disconnected stops
// consuming a core early, rare enough that ctx.Err() stays off the per-label
// path. The label count of one TimeSeries is chosen by the client, so the walk
// needs a cancellation point of its own. Must stay a power of two.
// The interval sits below maxPromLabelsPerSeries so the cadence still fires
// inside one production series (at labelIndex 0 and again mid-series), not
// only at the first label.
const labelContextCheckInterval = 1 << 7

// timeSeries returns (["metric_name", "key1", "value1", "key2", "value2", ...], firstSamplesOffset, error)
func (mb *prometheusMetricBuffer) timeSeries(ctx context.Context, tsBody []byte) ([]string, int, error) {
	ts := tsBody
	labelIndex := 0
	labelsSeen := 0 // every Label message, valid or not: drives the ctx check cadence
	var label []byte
	var err error
	var samplesOffset int
	var firstLabelLen int
	var labelBytes int

	labelBudget, byteBudget := mb.budgets()

	for len(ts) > 0 {
		switch ts[0] {
		case 0x0a: // repeated Label labels = 1;
			// count messages seen, not accepted labels: empty or incomplete
			// Label messages do not advance labelIndex but still cost parse time
			if labelsSeen&(labelContextCheckInterval-1) == 0 {
				if err := ctx.Err(); err != nil {
					return nil, 0, err
				}
			}
			labelsSeen++
			if len(mb.labels) < labelIndex+1 {
				mb.labels = append(mb.labels, prometheusLabel{})
			}
			mb.labels[labelIndex].name = nil
			mb.labels[labelIndex].value = nil

			if label, ts, err = pb.Bytes(ts[1:]); err != nil {
				return nil, 0, err
			}

			if firstLabelLen == 0 {
				firstLabelLen = len(tsBody) - len(ts)
			}

			for len(label) > 0 {
				switch label[0] {
				case 0x0a: // string name  = 1;
					if mb.labels[labelIndex].name, label, err = pb.Bytes(label[1:]); err != nil {
						return nil, 0, err
					}
				case 0x12: // string value = 2;
					if mb.labels[labelIndex].value, label, err = pb.Bytes(label[1:]); err != nil {
						return nil, 0, err
					}
				default:
					if label, err = pb.Skip(label); err != nil {
						return nil, 0, err
					}
				}
			}
			if mb.labels[labelIndex].name != nil && mb.labels[labelIndex].value != nil {
				labelBytes += escapedLen(mb.labels[labelIndex].name) + escapedLen(mb.labels[labelIndex].value)
				labelIndex++

				// Both budgets are checked where a label is counted, before the
				// walk builds any more of the series: the label count and the
				// label sizes are chosen by the client, so exceeding them is a
				// client error, not a parse failure. The context check above
				// comes first, so a request whose client is gone aborts without
				// being walked at all.
				if labelIndex > labelBudget {
					return nil, 0, fmt.Errorf("%w: %d labels in one time series, limit %d",
						errLabelBudget, labelIndex, labelBudget)
				}
				if labelBytes > byteBudget {
					return nil, 0, fmt.Errorf("%w: %d bytes of labels in one time series, limit %d",
						errLabelBudget, labelBytes, byteBudget)
				}
			}

			continue
		case 0x12: // repeated Sample samples = 2;
			if samplesOffset == 0 {
				samplesOffset = len(tsBody) - len(ts)
			}
		default: // unknown field
		}

		if ts, err = pb.Skip(ts); err != nil {
			return nil, 0, err
		}
	}

	var nameFound bool
	for i := 0; i < labelIndex; i++ {
		if bytes.Equal(mb.labels[i].name, []byte("__name__")) {
			if i != 0 {
				mb.labels[0], mb.labels[i] = mb.labels[i], mb.labels[0]
			}
			nameFound = true
			break
		}
	}

	if !nameFound {
		return nil, 0, errors.New("__name__ not found")
	}

	mb.metric[0] = unsafeString(mb.labels[0].value)

	mb.metricUsed = 1

	// check for sort

	sortRequired := false
	for i := 1; i < labelIndex-1; i++ {
		if bytes.Compare(mb.labels[i].name, mb.labels[i+1].name) > 0 {
			sortRequired = true
			break
		}
	}

	if sortRequired {
		// sort.Slice keeps this O(n log n) in a label count the client chooses;
		// the previous nested selection sort was O(n^2) there. __name__ stays at
		// index 0, so only the rest is ordered.
		labels := mb.labels[1:labelIndex]
		sort.Slice(labels, func(i, j int) bool {
			return bytes.Compare(labels[i].name, labels[j].name) < 0
		})
	}

	if labelIndex*2 > len(mb.metric) {
		for i := len(mb.metric); i < labelIndex*2; i++ {
			mb.metric = append(mb.metric, "")
		}
	}

	for i := 1; i < labelIndex; i++ {
		mb.metric[mb.metricUsed] = mb.urlQueryEscape(mb.labels[i].name)
		mb.metricUsed++
		mb.metric[mb.metricUsed] = mb.urlQueryEscape(mb.labels[i].value)
		mb.metricUsed++
	}

	return mb.metric[:mb.metricUsed], samplesOffset, nil
}
