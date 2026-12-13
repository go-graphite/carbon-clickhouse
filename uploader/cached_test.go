package uploader

import (
	"bytes"
	"os"
	"path/filepath"
	"sync"
	"testing"

	"github.com/lomik/carbon-clickhouse/helper/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// logRecorder is a zapcore.Core that keeps the entries an uploader logs, so a
// test can assert on them without decoding encoded output.
type logRecorder struct {
	zapcore.LevelEnabler

	mu      sync.Mutex
	entries []zapcore.Entry
	fields  [][]zapcore.Field
}

func newLogRecorder() (*logRecorder, *zap.Logger) {
	rec := &logRecorder{LevelEnabler: zapcore.DebugLevel}
	return rec, zap.New(rec)
}

func (r *logRecorder) With([]zapcore.Field) zapcore.Core { return r }

func (r *logRecorder) Check(entry zapcore.Entry, ce *zapcore.CheckedEntry) *zapcore.CheckedEntry {
	if r.Enabled(entry.Level) {
		return ce.AddCore(entry, r)
	}
	return ce
}

func (r *logRecorder) Write(entry zapcore.Entry, fields []zapcore.Field) error {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.entries = append(r.entries, entry)
	r.fields = append(r.fields, fields)
	return nil
}

func (r *logRecorder) Sync() error { return nil }

func (r *logRecorder) snapshot() ([]zapcore.Entry, [][]zapcore.Field) {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]zapcore.Entry(nil), r.entries...), append([][]zapcore.Field(nil), r.fields...)
}

// truncatedSpoolFile writes points to a fresh spool file and cuts the last
// four bytes off, so the final record ends mid-value and ReadRecord returns a
// non-EOF "record truncated" error. A truncated record is used instead of an
// oversize name because the latter only yields an error where the reader's
// name bound exists, while this fails on every reader version.
func truncatedSpoolFile(t *testing.T, points []point) string {
	t.Helper()
	require := require.New(t)

	tmp, err := writeFile(points, config.CompAlgoNone, 0)
	require.NoError(err)
	defer os.Remove(tmp)

	data, err := os.ReadFile(tmp)
	require.NoError(err)
	require.Greater(len(data), 4)

	path := filepath.Join(t.TempDir(), "spool.truncated")
	require.NoError(os.WriteFile(path, data[:len(data)-4], 0644))

	return path
}

// spoolFile writes points to a fresh, intact spool file.
func spoolFile(t *testing.T, points []point) string {
	t.Helper()
	require := require.New(t)

	tmp, err := writeFile(points, config.CompAlgoNone, 0)
	require.NoError(err)
	t.Cleanup(func() { os.Remove(tmp) })

	return tmp
}

// spoolParsers are the four production consumers that read spool files through
// cached.parser, one case per uploader.
func spoolParsers() []struct {
	name   string
	points []point
	parser func(*Base) *cached
} {
	plain := []point{
		{path: "test.metric.one", value: 1.0, time: 1559465760, date: 18049, version: 1559465760},
		{path: "test.metric.two", value: 2.0, time: 1559465760, date: 18049, version: 1559465760},
	}
	tagged := []point{
		{path: "test.metric.one?app=carbon-clickhouse&scope=writer", value: 1.0, time: 1559465760, date: 18049, version: 1559465760},
		{path: "test.metric.two?app=carbon-clickhouse&scope=writer", value: 2.0, time: 1559465760, date: 18049, version: 1559465760},
	}

	return []struct {
		name   string
		points []point
		parser func(*Base) *cached
	}{
		{"series", plain, func(b *Base) *cached { return NewSeries(b, false).cached }},
		{"tree", plain, func(b *Base) *cached { return NewTree(b).cached }},
		{"index", plain, func(b *Base) *cached { return NewIndex(b).cached }},
		{"tagged", tagged, func(b *Base) *cached { return NewTagged(b).cached }},
	}
}

func TestSpoolReadErrorLogged(t *testing.T) {
	for _, tt := range spoolParsers() {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			assert := assert.New(t)
			require := require.New(t)

			base := newLogTestBase(t)
			rec, logger := newLogRecorder()
			base.logger = logger
			u := tt.parser(base)

			var out bytes.Buffer
			n, _, err := u.parser(truncatedSpoolFile(t, tt.points), &out)
			require.NoError(err, "a corrupt spool record must not fail the batch")

			assert.Equal(uint64(1), n, "only the records in front of the truncated one may be consumed")
			assert.NotContains(out.String(), "test.metric.two",
				"the record behind the truncated one must not be emitted")

			entries, fields := rec.snapshot()
			require.Len(entries, 1, "a non-EOF read error must be logged exactly once")
			assert.Equal(zapcore.WarnLevel, entries[0].Level)
			assert.Equal("spool read", entries[0].Message)
			assert.Equal(tt.name, fieldString(fields[0], "type"))
			assert.Contains(fieldError(fields[0], "error"), "record truncated",
				"the log line must carry the read error")
		})
	}
}

func TestSpoolReadEOFNotLogged(t *testing.T) {
	for _, tt := range spoolParsers() {
		tt := tt
		t.Run(tt.name, func(t *testing.T) {
			assert := assert.New(t)
			require := require.New(t)

			base := newLogTestBase(t)
			rec, logger := newLogRecorder()
			base.logger = logger
			u := tt.parser(base)

			var out bytes.Buffer
			n, _, err := u.parser(spoolFile(t, tt.points), &out)
			require.NoError(err)

			assert.Equal(uint64(2), n, "both records must be consumed")
			assert.Contains(out.String(), "test.metric.two")

			entries, _ := rec.snapshot()
			assert.Empty(entries, "the normal end of a spool file must not be logged")
		})
	}
}

// fieldString returns the string value of the named field, "" when absent.
func fieldString(fields []zapcore.Field, key string) string {
	for _, f := range fields {
		if f.Key == key {
			return f.String
		}
	}
	return ""
}

// fieldError returns the message of the named error field, "" when absent.
func fieldError(fields []zapcore.Field, key string) string {
	for _, f := range fields {
		if f.Key == key && f.Interface != nil {
			if err, ok := f.Interface.(error); ok {
				return err.Error()
			}
		}
	}
	return ""
}

// newLogTestBase builds the minimal Base the four spool parsers need.
func newLogTestBase(t *testing.T) *Base {
	t.Helper()
	return &Base{
		queue:   make(chan string, 1024),
		inQueue: make(map[string]bool),
		logger:  zap.NewNop(),
		config:  &Config{TableName: "test"},
	}
}
