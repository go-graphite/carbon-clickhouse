package RowBinary

import (
	"bufio"
	"bytes"
	"encoding/binary"
	"io"
	"io/ioutil"
	"math"
	"os"
	"path/filepath"
	"testing"
)

func BenchmarkReadFileDirect(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		r, err := NewReader("testdata/default.1559465733030407809", false)
		if err != nil {
			b.Fatal(err)
		}
		n, err := io.Copy(ioutil.Discard, r)
		if err != nil || n != 20037 {
			b.Fatal()
		}
	}
}

func BenchmarkReadFileReverse(b *testing.B) {
	b.ReportAllocs()
	b.ResetTimer()

	for i := 0; i < b.N; i++ {
		r, err := NewReader("testdata/default.1559465733030407809", true)
		if err != nil {
			b.Fatal(err)
		}
		n, err := io.Copy(ioutil.Discard, r)
		if err != nil || n != 20037 {
			b.Fatal()
		}
	}
}

// writeSpoolRecord appends one record to a spool file: uvarint name length,
// name, value{8}, timestamp{4}, days{2}, version{4}.
func writeSpoolRecord(w io.Writer, name []byte, value float64, timestamp, version uint32) error {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], uint64(len(name)))
	if _, err := w.Write(buf[:n]); err != nil {
		return err
	}
	if _, err := w.Write(name); err != nil {
		return err
	}

	var tail [18]byte
	binary.LittleEndian.PutUint64(tail[0:8], math.Float64bits(value))
	binary.LittleEndian.PutUint32(tail[8:12], timestamp)
	binary.LittleEndian.PutUint16(tail[12:14], TimestampToDays(timestamp))
	binary.LittleEndian.PutUint32(tail[14:18], version)
	_, err := w.Write(tail[:])
	return err
}

func writeSpoolFile(t *testing.T, nameLen int) string {
	t.Helper()

	filename := filepath.Join(t.TempDir(), "spool")
	fd, err := os.Create(filename)
	if err != nil {
		t.Fatal(err)
	}
	defer fd.Close()

	w := bufio.NewWriter(fd)
	if err := writeSpoolRecord(w, []byte("good.metric"), 1, 1559465760, 0); err != nil {
		t.Fatal(err)
	}
	if err := writeSpoolRecord(w, bytes.Repeat([]byte{'a'}, nameLen), 1, 1559465760, 0); err != nil {
		t.Fatal(err)
	}
	if err := w.Flush(); err != nil {
		t.Fatal(err)
	}
	if err := fd.Close(); err != nil {
		t.Fatal(err)
	}

	return filename
}

// TestReadRecordRejectsOversizeName covers spool files whose record name does
// not fit r.line. The length comes from the file and must be rejected before
// r.line is sliced with it, or every spool consumer panics.
//
// A rejected record ends the file, like every other readRecord error, so the
// second ReadRecord must report io.EOF rather than resume at the next record.
func TestReadRecordRejectsOversizeName(t *testing.T) {
	for _, tc := range []struct {
		name    string
		nameLen int
	}{
		{name: "name alone overflows line", nameLen: 600000},
		// A 3-byte name length plus this name still fits line, the 18 fixed
		// bytes of the record that follow it do not.
		{name: "name fits, record tail does not", nameLen: len((&Reader{}).line) - 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r, err := NewReader(writeSpoolFile(t, tc.nameLen), false)
			if err != nil {
				t.Fatal(err)
			}
			defer r.Close()

			if name, err := r.ReadRecord(); err != nil || string(name) != "good.metric" {
				t.Fatalf("first record: name %q, err %v", name, err)
			}

			if name, err := r.ReadRecord(); err == nil {
				t.Fatalf("oversize name accepted: name %q", name)
			} else if name != nil {
				t.Fatalf("oversize name: got name %q with error %v", name, err)
			}

			if _, err := r.ReadRecord(); err != io.EOF {
				t.Fatalf("after rejected record: err %v, want io.EOF", err)
			}
		})
	}
}

// TestReadRecordAcceptsBoundaryName pins the acceptance boundary of the
// namelen bound: the largest names the writer side can emit must keep
// reading, so a future tightening of the bound fails here instead of
// silently dropping series.
func TestReadRecordAcceptsBoundaryName(t *testing.T) {
	// 524264 is the largest name today's writer paths emit; 524267 is the
	// reader's exact limit (len(line) - 3-byte length prefix - 18-byte tail)
	for _, nameLen := range []int{524264, 524267} {
		r, err := NewReader(writeSpoolFile(t, nameLen), false)
		if err != nil {
			t.Fatal(err)
		}
		defer r.Close()

		if name, err := r.ReadRecord(); err != nil || string(name) != "good.metric" {
			t.Fatalf("first record: name %q, err %v", name, err)
		}

		name, err := r.ReadRecord()
		if err != nil {
			t.Fatalf("%d-byte name rejected: %v", nameLen, err)
		}
		if len(name) != nameLen {
			t.Fatalf("%d-byte name: got %d bytes", nameLen, len(name))
		}

		if _, err := r.ReadRecord(); err != io.EOF {
			t.Fatalf("after boundary record: err %v, want io.EOF", err)
		}
	}
}
