package RowBinary

import (
	"bytes"
	"testing"
)

func TestWriteBufferWriteReversePath(t *testing.T) {
	wb := GetWriteBuffer()
	wb.WriteReversePath([]byte("a1.b2.c3"))

	if !bytes.Equal(wb.Bytes(), []byte("\bc3.b2.a1")) {
		t.FailNow()
	}
}

// fillToFree leaves exactly free bytes of space in wb. Write is a raw copy with
// no length prefix, so the remaining space is known exactly.
func fillToFree(wb *WriteBuffer, free int) {
	wb.Reset()
	wb.Write(bytes.Repeat([]byte{'f'}, WriteBufferSize-free))
}

// TestWriteBufferBoundsChecked checks that WriteGraphitePointChecked refuses a
// point whose record would cross len(Body) instead of truncating and letting the
// next fixed-size write panic, and that a record which fits is written exactly
// like WriteGraphitePoint.
func TestWriteBufferBoundsChecked(t *testing.T) {
	ts := uint32(1559465760)

	t.Run("refuses a record that does not fit", func(t *testing.T) {
		wb := GetWriteBuffer()
		defer wb.Release()

		fillToFree(wb, 100)
		used := wb.Used
		body := append([]byte(nil), wb.Bytes()...)

		name := bytes.Repeat([]byte{'n'}, 200)
		if wb.WriteGraphitePointChecked(name, 1.5, ts, ts) {
			t.Fatalf("WriteGraphitePointChecked() got true, want false for a %d-byte name with %d bytes free",
				len(name), WriteBufferSize-used)
		}
		if wb.Used != used {
			t.Errorf("WriteGraphitePointChecked() changed Used to %d, want %d", wb.Used, used)
		}
		if !bytes.Equal(wb.Bytes(), body) {
			t.Errorf("WriteGraphitePointChecked() changed the buffer body of a refused record")
		}
	})

	t.Run("writes a record that fits", func(t *testing.T) {
		wb := GetWriteBuffer()
		defer wb.Release()
		want := GetWriteBuffer()
		defer want.Release()

		// keep some content before the record: the checked write appends
		wb.WriteBytes([]byte("prefix"))
		want.WriteBytes([]byte("prefix"))

		name := []byte("carbon.agents.metric")
		if !wb.WriteGraphitePointChecked(name, 1.5, ts, ts) {
			t.Fatalf("WriteGraphitePointChecked() got false, want true for a record that fits")
		}
		want.WriteGraphitePoint(name, 1.5, ts, ts)

		if wb.Used != want.Used {
			t.Errorf("WriteGraphitePointChecked() wrote %d bytes, want %d", wb.Used, want.Used)
		}
		if !bytes.Equal(wb.Bytes(), want.Bytes()) {
			t.Errorf("WriteGraphitePointChecked() got %x, want %x", wb.Bytes(), want.Bytes())
		}
	})

	t.Run("writes into the space that is left", func(t *testing.T) {
		wb := GetWriteBuffer()
		defer wb.Release()

		// a 10-byte name needs 1+10+8+4+2+4 = 29 bytes
		fillToFree(wb, 34)
		used := wb.Used

		if !wb.WriteGraphitePointChecked([]byte("0123456789"), 2.5, ts, ts) {
			t.Fatalf("WriteGraphitePointChecked() got false, want true for a record that fits")
		}
		if wb.Used != used+29 {
			t.Errorf("WriteGraphitePointChecked() wrote %d bytes, want %d", wb.Used-used, 29)
		}
		if wb.Used > WriteBufferSize {
			t.Errorf("WriteGraphitePointChecked() left Used at %d, past len(Body) = %d", wb.Used, WriteBufferSize)
		}
	})

	t.Run("refuses a name longer than the buffer", func(t *testing.T) {
		wb := GetWriteBuffer()
		defer wb.Release()

		if wb.WriteGraphitePointChecked(bytes.Repeat([]byte{'n'}, WriteBufferSize), 1.5, ts, ts) {
			t.Fatalf("WriteGraphitePointChecked() got true, want false for a name longer than the buffer")
		}
		if wb.Used != 0 {
			t.Errorf("WriteGraphitePointChecked() changed Used to %d, want 0", wb.Used)
		}
	})

	t.Run("refuses a record in the short tail", func(t *testing.T) {
		wb := GetWriteBuffer()
		defer wb.Release()

		// a 1-byte name writes 1+1+8+4+2+4 = 20 bytes, but the reserve is
		// len+23, so 10 bytes free must refuse before writing any of them
		fillToFree(wb, 10)
		used := wb.Used

		if wb.WriteGraphitePointChecked([]byte("x"), 1.5, ts, ts) {
			t.Fatalf("WriteGraphitePointChecked() got true, want false for a record needing 20 bytes with 10 free")
		}
		if wb.Used != used {
			t.Errorf("WriteGraphitePointChecked() changed Used to %d, want %d", wb.Used, used)
		}
		if wb.Used > WriteBufferSize {
			t.Errorf("WriteGraphitePointChecked() left Used at %d, past len(Body) = %d", wb.Used, WriteBufferSize)
		}
	})
}
