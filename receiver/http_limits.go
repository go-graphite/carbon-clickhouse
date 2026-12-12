package receiver

import (
	"errors"
	"io"
	"net/http"
)

const (
	// maxHTTPBodySize is the maximum accepted request body size for the
	// HTTP receivers.
	maxHTTPBodySize = 64 << 20

	// maxSnappyDecodedSize is the maximum accepted decoded length of the
	// snappy payload in the prometheus receiver, a defence against snappy
	// bombs whose small compressed body claims a huge decoded size. It is the
	// absolute bound on what one request expands into, so it matches the body
	// cap: real remote-write requests are megabytes decoded, not tens of.
	maxSnappyDecodedSize = 64 << 20
)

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
