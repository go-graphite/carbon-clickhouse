package receiver

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"sync/atomic"
)

const (
	// maxHTTPBodySize is the maximum accepted request body size for the
	// HTTP receivers.
	maxHTTPBodySize = 64 << 20

	// maxSnappyDecodedSize is the maximum accepted decoded length of the
	// snappy payload in the prometheus receiver, a defence against snappy
	// bombs whose small compressed body claims a huge decoded size. It is
	// the absolute bound on what one request expands into, so it matches
	// the body cap: real remote-write requests are megabytes decoded, not
	// tens of. (Reconciled with the label-budget port's README "Request
	// limits" table, which documents 64 MiB.)
	maxSnappyDecodedSize = 64 << 20

	// maxSnappyDecodedOverhead is the headroom kept free below
	// maxSnappyDecodedSize. snappy.Decode allocates the declared decoded
	// length in one make() before it validates a single block, so a body
	// declaring the maximum must be refused by the length check, not by the
	// decoder that already committed the memory.
	maxSnappyDecodedOverhead = 1 << 20

	// maxSnappyExpansion bounds the declared decoded length relative to the
	// compressed body actually sent. A legitimate remote-write payload
	// compresses metric data well within 32x; a hostile body declaring more
	// than that is a decompression bomb sizing its allocation from the
	// declaration, not from the bytes present.
	maxSnappyExpansion = 32

	// DefaultMaxInflightRequests bounds how many HTTP metric requests a single
	// listener handles at once. Every in-flight request pins at least its write
	// buffer and, in the prometheus receiver, its decoded body, so without a
	// cap the number of open connections decides the process's peak heap. It is
	// the fallback used when max-in-flight-requests is 0 or unset.
	DefaultMaxInflightRequests = 16
)

// snappyDecodedLenAllowed reports whether a snappy block of compressedLen
// bytes declaring decodedLen decoded bytes may be handed to snappy.Decode.
// Both bounds are needed: the absolute cap keeps the allocation within
// maxSnappyDecodedSize, and the expansion bound keeps it proportional to the
// bytes the sender actually provided, so a tiny body cannot reserve memory
// near the cap.
//
// The arguments are int64 so the expansion product cannot wrap on 32-bit
// builds, where int is 32 bits and 32*compressedLen overflows for bodies above
// 64 MiB / 32 * ... (e.g. 64 MiB compressed).
func snappyDecodedLenAllowed(decodedLen, compressedLen int64) bool {
	if decodedLen > maxSnappyDecodedSize-maxSnappyDecodedOverhead {
		return false
	}
	return decodedLen <= maxSnappyExpansion*compressedLen+maxSnappyDecodedOverhead
}

// maxInflightRequestsHardCap is the largest in-flight cap an option may set:
// anything higher would silently disable the gate (a buffered channel costs
// nothing) instead of bounding it, and on 32-bit the int conversion of a
// uint32 near math.MaxUint32 would panic make().
const maxInflightRequestsHardCap = 1 << 20

// MaxInflightRequests creates an option for New constructor: it bounds how many
// requests one HTTP listener serves at once (0 means
// DefaultMaxInflightRequests).
func MaxInflightRequests(n uint32) Option {
	return func(r interface{}) error {
		if n > maxInflightRequestsHardCap {
			return fmt.Errorf("max-in-flight-requests %d exceeds %d", n, maxInflightRequestsHardCap)
		}
		if t, ok := r.(*Base); ok {
			t.maxInflightRequests = n
		}
		return nil
	}
}

// initInflight sizes the in-flight gate. A cap of 0 falls back to
// DefaultMaxInflightRequests instead of meaning "unlimited": a receiver built
// without the option must not silently reopen the hole.
func (base *Base) initInflight() {
	n := base.maxInflightRequests
	if n == 0 || n > maxInflightRequestsHardCap {
		n = DefaultMaxInflightRequests
	}
	base.inflightSlots = make(chan struct{}, n)
}

// acquireInflight takes an in-flight slot without blocking; false means the
// caller must refuse the request before reading its body.
func (base *Base) acquireInflight() bool {
	select {
	case base.inflightSlots <- struct{}{}:
		return true
	default:
		return false
	}
}

// rejectOverloaded refuses a request that found the gate full. Connection:
// close makes net/http skip draining the unread request body before it writes
// the response: a client that declares a Content-Length and withholds the
// bytes would otherwise hold the 503 back until the read timeout, and an
// overloaded server gains nothing from keeping that connection alive.
func (base *Base) rejectOverloaded(w http.ResponseWriter) {
	atomic.AddUint64(&base.stat.rejected, 1)
	w.Header().Set("Retry-After", "5")
	w.Header().Set("Connection", "close")
	http.Error(w, "carbon-clickhouse too many concurrent requests", http.StatusServiceUnavailable)
}

// releaseInflight gives the slot back once the request is done with its
// buffers.
func (base *Base) releaseInflight() {
	<-base.inflightSlots
}

// readLimitedBody reads the request body up to maxHTTPBodySize. On error it
// returns the HTTP status to answer with, next to the error: 413 when the
// body exceeds the limit, 400 for any other read error. On success the
// status is 0.
func readLimitedBody(w http.ResponseWriter, r *http.Request) ([]byte, int, error) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxHTTPBodySize))
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			return nil, http.StatusRequestEntityTooLarge, err
		}
		return nil, http.StatusBadRequest, err
	}
	return body, 0, nil
}
