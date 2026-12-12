package pb

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestBytesRejectsOversizeLength pins the length-prefix bounds: a declared
// length larger than the bytes that are actually left must be rejected
// before it is converted to int (an int conversion of an attacker-controlled
// prefix turns negative on 32-bit platforms and panics on slicing), and a
// varint longer than the 10 bytes a 64-bit value needs must be rejected
// instead of being shifted into a wrapped value.
func TestBytesRejectsOversizeLength(t *testing.T) {
	t.Run("Bytes", func(t *testing.T) {
		// 5-byte varint declaring 0xFFFFFFFF with no payload following it
		frame := []byte{0xff, 0xff, 0xff, 0xff, 0x0f}

		var (
			b    []byte
			rest []byte
			err  error
		)
		require.NotPanics(t, func() { b, rest, err = Bytes(frame) })

		assert.ErrorIs(t, err, ErrorTruncated)
		assert.Nil(t, b)
		assert.NotNil(t, rest)
	})

	t.Run("BytesOversizeWithPayload", func(t *testing.T) {
		// declares 4 GiB but carries two bytes
		frame := []byte{0xff, 0xff, 0xff, 0xff, 0x0f, 0xaa, 0xbb}

		var err error
		require.NotPanics(t, func() { _, _, err = Bytes(frame) })
		assert.ErrorIs(t, err, ErrorTruncated)
	})

	t.Run("BytesExact", func(t *testing.T) {
		frame := []byte{0x02, 0xaa, 0xbb, 0xcc}

		b, rest, err := Bytes(frame)
		require.NoError(t, err)
		assert.Equal(t, []byte{0xaa, 0xbb}, b)
		assert.Equal(t, []byte{0xcc}, rest)
	})

	t.Run("Uint64RejectsOverlongVarint", func(t *testing.T) {
		// 11 bytes: longer than any 64-bit varint. The terminating byte makes
		// the pre-fix loop return a silently wrapped value instead of an error.
		frame := []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x01}

		var (
			v   uint64
			err error
		)
		require.NotPanics(t, func() { v, _, err = Uint64(frame) })

		assert.ErrorIs(t, err, ErrorTruncated)
		assert.Zero(t, v)
	})

	t.Run("Uint64RejectsTenthByteOverflow", func(t *testing.T) {
		// 10 bytes, but the last byte carries more than the single value
		// bit that still fits: the shift would silently wrap the result
		frame := []byte{0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x80, 0x02}

		var (
			v   uint64
			err error
		)
		require.NotPanics(t, func() { v, _, err = Uint64(frame) })

		assert.ErrorIs(t, err, ErrorTruncated)
		assert.Zero(t, v)
	})

	t.Run("Uint64AcceptsMaxLength", func(t *testing.T) {
		// 10-byte varint for math.MaxUint64
		frame := []byte{0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0xff, 0x01}

		v, rest, err := Uint64(frame)
		require.NoError(t, err)
		assert.Equal(t, ^uint64(0), v)
		assert.Empty(t, rest)
	})
}
