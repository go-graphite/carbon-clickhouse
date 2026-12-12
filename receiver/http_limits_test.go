package receiver

import (
	"bytes"
	"encoding/binary"
	"net/http"
	"net/http/httptest"
	"runtime"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/tags"
)

// expectNoSpoolData checks that no write buffer arrives on the receiver's
// writeChan within a short grace window: a request rejected for its body
// size must not have written (partial) data to the spool.
func expectNoSpoolData(t *testing.T, writeChan chan *RowBinary.WriteBuffer) {
	t.Helper()
	select {
	case b := <-writeChan:
		b.Release()
		t.Fatal("rejected request wrote a buffer to the spool")
	case <-time.After(100 * time.Millisecond):
	}
}

func TestPrometheusBodyTooLarge(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 1)
	rcv, err := New("prometheus://127.0.0.1:0", tags.DisabledTagConfig(),
		WriteChan(writeChan),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer rcv.Stop()
	p := rcv.(*PrometheusRemoteWrite)

	w := httptest.NewRecorder()
	p.ServeHTTP(w, httptest.NewRequest("POST", "/", bytes.NewReader(make([]byte, maxHTTPBodySize+1))))

	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body status: got %d, want 413", w.Code)
	}
	expectNoSpoolData(t, writeChan)
}

func TestPrometheusSnappyBomb(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 1)
	rcv, err := New("prometheus://127.0.0.1:0", tags.DisabledTagConfig(),
		WriteChan(writeChan),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer rcv.Stop()
	p := rcv.(*PrometheusRemoteWrite)

	// A snappy block whose length header claims a decoded size above
	// maxSnappyDecodedSize. DecodedLen reads only the header, so the
	// receiver must reject it before allocating the decoded size.
	var bomb bytes.Buffer
	var hdr [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(hdr[:], uint64(maxSnappyDecodedSize)+1)
	bomb.Write(hdr[:n])
	bomb.Write([]byte("not a valid snappy block"))

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	w := httptest.NewRecorder()
	p.ServeHTTP(w, httptest.NewRequest("POST", "/", bytes.NewReader(bomb.Bytes())))
	runtime.ReadMemStats(&after)

	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("snappy bomb status: got %d, want 413", w.Code)
	}
	if growth := int64(after.TotalAlloc) - int64(before.TotalAlloc); growth > 32<<20 {
		t.Fatalf("snappy bomb: receiver allocated %d bytes; the decoded size must not be allocated", growth)
	}
	expectNoSpoolData(t, writeChan)
}

// TestSnappyDecodedLimit pins the documented bound on what one prometheus
// request may be expanded into: the decoded payload is capped at the body cap,
// so a request cannot grow beyond it (README, "Request limits").
func TestSnappyDecodedLimit(t *testing.T) {
	if maxSnappyDecodedSize != 64<<20 {
		t.Fatalf("maxSnappyDecodedSize = %d, want the documented 64 MiB", maxSnappyDecodedSize)
	}
	if maxSnappyDecodedSize > maxHTTPBodySize {
		t.Fatalf("maxSnappyDecodedSize (%d) exceeds maxHTTPBodySize (%d)", maxSnappyDecodedSize, maxHTTPBodySize)
	}
}

func TestTelegrafBodyTooLarge(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 1)
	rcv, err := New("telegraf+http+json://127.0.0.1:0", tags.DisabledTagConfig(),
		WriteChan(writeChan),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer rcv.Stop()
	tj := rcv.(*TelegrafHttpJson)

	w := httptest.NewRecorder()
	tj.ServeHTTP(w, httptest.NewRequest("POST", "/", bytes.NewReader(make([]byte, maxHTTPBodySize+1))))

	if w.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("oversized body status: got %d, want 413", w.Code)
	}
	expectNoSpoolData(t, writeChan)
}

func TestHTTPServerTimeouts(t *testing.T) {
	cases := []struct {
		dsn string
		srv func(Receiver) *http.Server
	}{
		{
			dsn: "prometheus://127.0.0.1:0",
			srv: func(rcv Receiver) *http.Server { return rcv.(*PrometheusRemoteWrite).server() },
		},
		{
			dsn: "telegraf+http+json://127.0.0.1:0",
			srv: func(rcv Receiver) *http.Server { return rcv.(*TelegrafHttpJson).server() },
		},
	}
	for _, c := range cases {
		rcv, err := New(c.dsn, tags.DisabledTagConfig())
		if err != nil {
			t.Fatal(err)
		}
		s := c.srv(rcv)
		if s == nil {
			t.Fatalf("%s: http server is nil", c.dsn)
		}
		if s.ReadHeaderTimeout != 10*time.Second {
			t.Fatalf("%s: ReadHeaderTimeout = %v, want 10s", c.dsn, s.ReadHeaderTimeout)
		}
		if s.IdleTimeout != 2*time.Minute {
			t.Fatalf("%s: IdleTimeout = %v, want 2m", c.dsn, s.IdleTimeout)
		}
		rcv.Stop()
	}
}
