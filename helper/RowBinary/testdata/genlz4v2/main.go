//go:build ignore

// Command genlz4v2 generates the committed LZ4 fixture
// helper/RowBinary/testdata/lz4_v2_fixture.lz4 with the v2 lz4 writer
// (github.com/pierrec/lz4 v2.6.1+incompatible), using exactly the header the
// old carbon-clickhouse writer set by default:
//
//	lz4.Header{BlockMaxSize: 4 << 20, CompressionLevel: 0}
//
// The frame carries three RowBinary records written with
// RowBinary.WriteBuffer.WriteGraphitePoint:
//
//	("a.b", 1.5) at ts=now, ("c.d", 2.5) at ts=now+1, ("e.f", 3.5) at ts=now+2
//	with now = 1559465760 and version = timestamp; the Date field is filled
//	by WriteGraphitePoint with RowBinary.TimestampToDays(ts). The writer is
//	Closed so the frame trailer is present: the reader must see exactly the
//	three records and then EOF.
//
// Regenerate (only valid while go.mod still requires github.com/pierrec/lz4
// v2 — after the v4 migration this file no longer compiles against v2, which
// is intentional):
//
//	GOFLAGS=-mod=mod go run helper/RowBinary/testdata/genlz4v2/main.go helper/RowBinary/testdata/lz4_v2_fixture.lz4
//
// DO NOT regenerate or rewrite the committed fixture. It is the compatibility
// contract proving that the v4-based RowBinary.NewReader reads spool bytes an
// old (v2) binary wrote once per TestReadV2Lz4Fixture; it must stay
// byte-identical forever.
package main

import (
	"fmt"
	"os"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/pierrec/lz4"
)

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintf(os.Stderr, "usage: %s <output.lz4>\n", os.Args[0])
		os.Exit(1)
	}

	now := uint32(1559465760)

	points := []struct {
		name  string
		value float64
		ts    uint32
	}{
		{"a.b", 1.5, now},
		{"c.d", 2.5, now + 1},
		{"e.f", 3.5, now + 2},
	}

	file, err := os.Create(os.Args[1])
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	lz4w := lz4.NewWriter(file)
	lz4w.Header = lz4.Header{
		BlockMaxSize:     4 << 20,
		CompressionLevel: 0,
	}

	var wb RowBinary.WriteBuffer
	for _, p := range points {
		wb.Reset()
		wb.WriteGraphitePoint([]byte(p.name), p.value, p.ts, p.ts)
		if _, err := lz4w.Write(wb.Bytes()); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	}

	// Close writes the frame trailer; without it the file is truncated and
	// the reader would not see exactly three records and then EOF.
	if err := lz4w.Close(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}

	if err := file.Close(); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}
