package receiver

import (
	"bytes"
	"encoding/binary"
	"io"
	"runtime"
	"testing"
	"testing/iotest"

	"github.com/lomik/graphite-pickle/framing"
)

func frameWithHeader(declared uint32, payload []byte) []byte {
	b := make([]byte, 4, 4+len(payload))
	binary.BigEndian.PutUint32(b, declared)
	return append(b, payload...)
}

// A peer that declares a huge frame but sends no payload must not make us
// allocate the declared size.
func TestReadPickleFrameHeaderOnlyDoesNotAllocateDeclared(t *testing.T) {
	in := frameWithHeader(maxPickleMessageSize, nil)

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := readPickleFrame(bytes.NewReader(in), maxPickleMessageSize)
	runtime.ReadMemStats(&after)

	if err == nil {
		t.Fatal("expected an error for a truncated frame")
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 1<<20 {
		t.Errorf("allocated %d bytes for a header-only frame declaring %d", got, maxPickleMessageSize)
	}
}

// Allocation tracks the bytes actually received, not the declaration.
func TestReadPickleFrameTruncatedPayloadAllocationBounded(t *testing.T) {
	in := frameWithHeader(maxPickleMessageSize, bytes.Repeat([]byte{1}, 300<<10))

	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := readPickleFrame(bytes.NewReader(in), maxPickleMessageSize)
	runtime.ReadMemStats(&after)

	if err != io.ErrUnexpectedEOF {
		t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
	}
	if got := after.TotalAlloc - before.TotalAlloc; got > 4<<20 {
		t.Errorf("allocated %d bytes for 300 KiB received", got)
	}
}

func TestReadPickleFrameWellFormed(t *testing.T) {
	for _, n := range []int{0, 1, 100, 64 << 10, 64<<10 + 1, 1 << 20} {
		payload := bytes.Repeat([]byte("abcdefg"), n/7+1)[:n]
		in := append(frameWithHeader(uint32(n), payload), frameWithHeader(3, []byte("xyz"))...)
		// OneByteReader forces the frame to span as many reads as it has bytes.
		r := iotest.OneByteReader(bytes.NewReader(in))

		got, err := readPickleFrame(r, 1<<20)
		if err != nil {
			t.Fatalf("n=%d: %v", n, err)
		}
		if !bytes.Equal(got, payload) {
			t.Fatalf("n=%d: payload mismatch", n)
		}
		got, err = readPickleFrame(r, 1<<20)
		if err != nil || string(got) != "xyz" {
			t.Fatalf("n=%d: second frame = %q, %v", n, got, err)
		}
		if _, err = readPickleFrame(r, 1<<20); err != io.EOF {
			t.Fatalf("n=%d: end of stream err = %v, want io.EOF", n, err)
		}
	}
}

func TestReadPickleFrameExactMax(t *testing.T) {
	const max = 3<<20 + 5
	payload := bytes.Repeat([]byte{7}, max)
	got, err := readPickleFrame(bytes.NewReader(frameWithHeader(max, payload)), max)
	if err != nil || !bytes.Equal(got, payload) {
		t.Fatalf("exact-max frame: len=%d err=%v", len(got), err)
	}
}

func TestReadPickleFrameOversizedRefused(t *testing.T) {
	_, err := readPickleFrame(bytes.NewReader(frameWithHeader(maxPickleMessageSize+1, nil)), maxPickleMessageSize)
	if err != framing.ErrPrefixLength {
		t.Fatalf("err = %v, want framing.ErrPrefixLength", err)
	}
}

func TestReadPickleFrameShortHeader(t *testing.T) {
	if _, err := readPickleFrame(bytes.NewReader([]byte{0, 0}), 10); err != io.ErrUnexpectedEOF {
		t.Fatalf("err = %v, want io.ErrUnexpectedEOF", err)
	}
}
