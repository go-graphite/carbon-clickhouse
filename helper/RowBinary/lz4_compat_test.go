package RowBinary

import (
	"io"
	"os"
	"path/filepath"
	"testing"

	"github.com/pierrec/lz4/v4"
)

// fixturePoints are the three records inside testdata/lz4_v2_fixture.lz4,
// written by the v2 lz4 writer from testdata/genlz4v2/main.go with the old
// default header (4MB blocks, level 0, content checksum on).
var fixturePoints = []struct {
	name  string
	value float64
	ts    uint32
}{
	{"a.b", 1.5, 1559465760},
	{"c.d", 2.5, 1559465761},
	{"e.f", 3.5, 1559465762},
}

// reversedFixturePoints maps each fixture point name to its component-wise
// reversal ("a.b" -> "b.a"), the name the reverse reader must return.
var reversedFixturePoints = []string{"b.a", "d.c", "f.e"}

func checkFixtureRecord(t *testing.T, i int, name []byte, r *Reader, want string, value float64, ts uint32) {
	t.Helper()
	if string(name) != want {
		t.Errorf("record %d: name = %q, want %q", i, name, want)
	}
	if got := r.Value(); got != value {
		t.Errorf("record %d: value = %v, want %v", i, got, value)
	}
	if got := r.Timestamp(); got != ts {
		t.Errorf("record %d: timestamp = %d, want %d", i, got, ts)
	}
	if got, expected := r.Days(), TimestampToDays(ts); got != expected {
		t.Errorf("record %d: days = %d, want %d", i, got, expected)
	}
	if got := r.Version(); got != ts {
		t.Errorf("record %d: version = %d, want %d", i, got, ts)
	}
}

// TestReadV2Lz4Fixture is the v2-spool compatibility contract: a .lz4 chunk
// written by the old (v2) writer must decode with the exact records through
// RowBinary.NewReader. The fixture was generated once by
// testdata/genlz4v2/main.go while go.mod still required github.com/pierrec/lz4
// v2 and must never be rewritten; this test now runs the v4-based reader
// against it.
func TestReadV2Lz4Fixture(t *testing.T) {
	// the fixture stores UTC days; the reader checks days against TimestampToDays
	SetUTCDate()
	defer SetDefaultDate()

	r, err := NewReader("testdata/lz4_v2_fixture.lz4", false)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	for i, want := range fixturePoints {
		name, err := r.ReadRecord()
		if err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
		checkFixtureRecord(t, i, name, r, want.name, want.value, want.ts)
	}

	if _, err := r.ReadRecord(); err != io.EOF {
		t.Fatalf("expected io.EOF after 3 records, got %v", err)
	}

	// Guard the shared parse path: a reverse reader over the same fixture
	// must come back with component-wise reversed names and the same fields.
	rr, err := NewReader("testdata/lz4_v2_fixture.lz4", true)
	if err != nil {
		t.Fatal(err)
	}
	defer rr.Close()

	for i, want := range fixturePoints {
		name, err := rr.ReadRecord()
		if err != nil {
			t.Fatalf("reverse record %d: %v", i, err)
		}
		checkFixtureRecord(t, i, name, rr, reversedFixturePoints[i], want.value, want.ts)
	}

	if _, err := rr.ReadRecord(); err != io.EOF {
		t.Fatalf("expected io.EOF after 3 reverse records, got %v", err)
	}
}

// TestLz4RoundTripV4 writes the fixture records with a v4 writer using the
// production lz4 options (4MB blocks, Fast level, default content checksum)
// and reads them back through NewReader: the .lz4 suffix of the file name
// drives decompression there.
func TestLz4RoundTripV4(t *testing.T) {
	fn := filepath.Join(t.TempDir(), "rt.lz4")

	f, err := os.Create(fn)
	if err != nil {
		t.Fatal(err)
	}

	lz4w := lz4.NewWriter(f)
	if err := lz4w.Apply(
		lz4.BlockSizeOption(lz4.Block4Mb),
		lz4.CompressionLevelOption(lz4.Fast),
	); err != nil {
		t.Fatal(err)
	}

	var wb WriteBuffer
	for _, want := range fixturePoints {
		wb.Reset()
		wb.WriteGraphitePoint([]byte(want.name), want.value, want.ts, want.ts)
		if _, err := lz4w.Write(wb.Bytes()); err != nil {
			t.Fatal(err)
		}
	}
	if err := lz4w.Close(); err != nil {
		t.Fatal(err)
	}
	if err := f.Close(); err != nil {
		t.Fatal(err)
	}

	r, err := NewReader(fn, false)
	if err != nil {
		t.Fatal(err)
	}
	defer r.Close()

	for i, want := range fixturePoints {
		name, err := r.ReadRecord()
		if err != nil {
			t.Fatalf("record %d: %v", i, err)
		}
		checkFixtureRecord(t, i, name, r, want.name, want.value, want.ts)
	}

	if _, err := r.ReadRecord(); err != io.EOF {
		t.Fatalf("expected io.EOF after 3 records, got %v", err)
	}
}
