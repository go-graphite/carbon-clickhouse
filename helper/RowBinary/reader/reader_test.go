package reader

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

// pointRecord returns a well-formed graphite point record whose name is nameLen
// bytes long.
func pointRecord(nameLen int) []byte {
	var (
		lenBuf [binary.MaxVarintLen64]byte
		buf    bytes.Buffer
	)

	buf.Write(lenBuf[:binary.PutUvarint(lenBuf[:], uint64(nameLen))])
	buf.Write(bytes.Repeat([]byte{'a'}, nameLen))

	// value{8}, timestamp{4}, days{2}, version{4}
	body := make([]byte, 18)
	binary.LittleEndian.PutUint64(body[0:], 0)
	binary.LittleEndian.PutUint32(body[8:], 1700000000)
	binary.LittleEndian.PutUint16(body[12:], 19671)
	buf.Write(body)

	return buf.Bytes()
}

// TestReadRejectsOversizeName: the write side legitimately emits names up to
// ~524 KiB and spool files are untrusted input, so a name length beyond the
// reader's internal buffer must come back as an error, not as an out-of-range
// slice of that buffer.
func TestReadRejectsOversizeName(t *testing.T) {
	// the acceptance boundary is len(r.buf) = 65536, inclusive: a future
	// tightening of the bound (any cap below 65536) must fail here, not only
	// at 70000
	for _, nameLen := range []int{SIZE_INT8, 65535, 65536} {
		point, err := NewReader(bytes.NewReader(pointRecord(nameLen))).ReadGraphitePoint()
		if err != nil {
			t.Fatalf("ReadGraphitePoint with a %d-byte name: %v", nameLen, err)
		}
		if len(point.Path) != nameLen {
			t.Fatalf("path length: got %d, want %d", len(point.Path), nameLen)
		}
	}

	for _, nameLen := range []int{65537, 70000} {
		_, err := NewReader(bytes.NewReader(pointRecord(nameLen))).ReadGraphitePoint()
		if !errors.Is(err, ErrLengthOverflow) {
			t.Fatalf("ReadGraphitePoint with a %d-byte name: got %v, want %v", nameLen, err, ErrLengthOverflow)
		}
	}
}
