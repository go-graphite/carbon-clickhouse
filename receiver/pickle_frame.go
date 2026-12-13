package receiver

import (
	"encoding/binary"
	"io"

	"github.com/lomik/graphite-pickle/framing"
)

// pickleFrameInitialCap is the most that is allocated up front for a frame,
// whatever size its header declares.
const pickleFrameInitialCap = 64 << 10

// readPickleFrame reads one 4-byte big-endian length-prefixed frame from r.
//
// The buffer grows (doubling) with the bytes that actually arrive instead of
// being allocated from the declared length, so a peer that sends only a header
// declaring up to max bytes costs a bounded allocation rather than max bytes.
// A declared size above max yields framing.ErrPrefixLength. The returned slice
// is freshly allocated and owned by the caller.
func readPickleFrame(r io.Reader, max uint32) ([]byte, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		return nil, err
	}
	size := int(binary.BigEndian.Uint32(hdr[:]))
	if uint32(size) > max {
		return nil, framing.ErrPrefixLength
	}

	buf := make([]byte, 0, min(size, pickleFrameInitialCap))
	for len(buf) < size {
		if len(buf) == cap(buf) {
			grown := make([]byte, len(buf), min(size, 2*cap(buf)))
			copy(grown, buf)
			buf = grown
		}
		n, err := io.ReadFull(r, buf[len(buf):cap(buf)])
		buf = buf[:len(buf)+n]
		if err != nil {
			if err == io.EOF {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
	}
	return buf, nil
}
