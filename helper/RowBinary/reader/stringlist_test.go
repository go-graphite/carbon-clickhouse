package reader

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

// TestReadStringListRejectsOversizeCount covers a string list whose element
// count is declared by the stream. The count is an untrusted uvarint, so
// make([]string, int(u)) must not be reached for a count no real list has.
func TestReadStringListRejectsOversizeCount(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count uint64
	}{
		{name: "hostile uvarint maximum", count: 1<<56 - 1},
		{name: "1<<40", count: 1 << 40},
		{name: "just above the limit", count: maxStringListLen + 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var buf [binary.MaxVarintLen64]byte
			n := binary.PutUvarint(buf[:], tc.count)

			sList, err := NewReader(bytes.NewReader(buf[:n])).ReadStringList()
			if err == nil {
				t.Fatalf("count %d accepted: %d strings", tc.count, len(sList))
			}
			if !errors.Is(err, ErrTooManyStrings) {
				t.Fatalf("count %d: err %v, want %v", tc.count, err, ErrTooManyStrings)
			}
		})
	}
}

func TestReadStringList(t *testing.T) {
	var buf bytes.Buffer
	var length [binary.MaxVarintLen64]byte

	buf.Write(length[:binary.PutUvarint(length[:], 2)])
	for _, tag := range []string{"app=carbon", "project=carbon"} {
		buf.Write(length[:binary.PutUvarint(length[:], uint64(len(tag)))])
		buf.WriteString(tag)
	}

	sList, err := NewReader(bytes.NewReader(buf.Bytes())).ReadStringList()
	if err != nil {
		t.Fatal(err)
	}
	if len(sList) != 2 || sList[0] != "app=carbon" || sList[1] != "project=carbon" {
		t.Fatalf("got %q", sList)
	}
}

// TestReadStringListAcceptsLimit pins the acceptance boundary: a count of
// maxStringListLen is a legitimate list and must not be rejected, so a future
// tightening of the cap fails here instead of silently dropping lists.
func TestReadStringListAcceptsLimit(t *testing.T) {
	var buf bytes.Buffer
	var length [binary.MaxVarintLen64]byte

	buf.Write(length[:binary.PutUvarint(length[:], maxStringListLen)])
	for i := 0; i < maxStringListLen; i++ {
		// empty strings: one 0x00 length byte each
		buf.Write(length[:binary.PutUvarint(length[:], 0)])
	}

	sList, err := NewReader(bytes.NewReader(buf.Bytes())).ReadStringList()
	if err != nil {
		t.Fatalf("count %d: err %v, want nil", maxStringListLen, err)
	}
	if len(sList) != maxStringListLen {
		t.Fatalf("got %d strings, want %d", len(sList), maxStringListLen)
	}
}
