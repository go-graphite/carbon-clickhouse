package uploader

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/lomik/carbon-clickhouse/helper/config"
	"github.com/lomik/zapwriter"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestTruncatedChunkCounted pins the parse contract of the points uploader: a
// chunk whose last record was cut short must be reported as an error (with the
// intact prefix still counted), not swallowed as a clean end of file. The
// upload then fails the batch (the handle loop logs "handle failed" and does
// not MarkAsFinished) instead of uploading the prefix as a success.
func TestTruncatedChunkCounted(t *testing.T) {
	now := uint32(1559465760)
	points := []point{
		{path: "test.metric.one", value: 1.0, time: now, date: 18049, version: now},
		{path: "test.metric.two", value: 2.0, time: now, date: 18049, version: now},
	}

	complete, err := writeFile(points, config.CompAlgoNone, 0)
	require.NoError(t, err)
	defer os.Remove(complete)

	data, err := os.ReadFile(complete)
	require.NoError(t, err)
	require.Greater(t, len(data), 5)

	// mid-record truncation: the last 5 bytes of the second record are gone
	truncated := filepath.Join(t.TempDir(), "truncated")
	require.NoError(t, os.WriteFile(truncated, data[:len(data)-5], 0644))

	base := &Base{
		queue:   make(chan string, 1024),
		inQueue: make(map[string]bool),
		logger:  zapwriter.Logger("upload"),
		config:  &Config{TableName: "test"},
	}
	u := NewPoints(base, false)

	n, err := u.parseAndFilter(truncated, io.Discard)
	require.Error(t, err, "a truncated chunk must not parse as a success")
	assert.Contains(t, err.Error(), "record truncated")
	assert.False(t, errors.Is(err, io.EOF), "a truncation must not be mistaken for a clean EOF")
	assert.Equal(t, uint64(1), n, "the intact prefix is still counted")

	// Pin: a complete chunk still parses cleanly.
	n, err = u.parseAndFilter(complete, io.Discard)
	require.NoError(t, err)
	assert.Equal(t, uint64(2), n)
}
