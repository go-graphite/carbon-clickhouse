package uploader

import (
	"bytes"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/lomik/carbon-clickhouse/helper/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestInsertRowBinaryLimitsResponse pins that the error path reads a bounded
// amount of the response body: a hostile or broken ClickHouse endpoint that
// streams megabytes must not be copied into memory (and into the error
// string, which ends up in the log).
func TestInsertRowBinaryLimitsResponse(t *testing.T) {
	const bodySize = 1 << 20

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Clickhouse-Exception-Code", "241")
		w.WriteHeader(http.StatusInternalServerError)
		_, _ = w.Write(bytes.Repeat([]byte("x"), bodySize))
	}))
	defer srv.Close()

	cfg := &Config{
		TableName: "test",
		URL:       srv.URL,
		Timeout:   &config.Duration{},
	}
	require.NoError(t, cfg.Parse())

	base := &Base{
		queue:   make(chan string, 1024),
		inQueue: make(map[string]bool),
		config:  cfg,
	}

	// an already closed pipe sends an empty body, the server fails regardless
	pr, pw := io.Pipe()
	require.NoError(t, pw.Close())

	err := base.insertRowBinary("test", pr)
	require.Error(t, err)
	assert.Contains(t, err.Error(), "clickhouse exception code 241")
	assert.Contains(t, err.Error(), "truncated at 64 KiB")
	assert.LessOrEqual(t, len(err.Error()), (64<<10)+256, "response body copied into the error must be capped at 64 KiB plus the truncation marker")
}
