package receiver

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/tags"
	pickle "github.com/lomik/graphite-pickle"
	ogorek "github.com/lomik/og-rek"
)

// pickleSeries appends (name, (ts, value)) to b, with name as a BINUNICODE
// string so it may be longer than 255 bytes.
func pickleSeries(b *bytes.Buffer, name string, ts uint32, value float64) {
	b.WriteByte('(')
	b.WriteByte('X')
	var lb [4]byte
	binary.LittleEndian.PutUint32(lb[:], uint32(len(name)))
	b.Write(lb[:])
	b.WriteString(name)
	b.WriteByte('(')
	var ib [4]byte
	binary.LittleEndian.PutUint32(ib[:], ts)
	b.WriteByte('J')
	b.Write(ib[:])
	b.WriteByte('G')
	var fb [8]byte
	binary.BigEndian.PutUint64(fb[:], math.Float64bits(value))
	b.Write(fb[:])
	b.WriteString("tt")
}

// A BINSTRING carries its own length field, which is attacker-controlled input.
// The decoder must not size an allocation from it: the audited payload below is
// five bytes declaring 0xffffffff, which used to reserve 4 GiB before a single
// payload byte was read. A declared length above the listener's frame cap
// (maxPickleMessageSize) must be a plain decode error instead.
func TestPickleBinstringAllocationCap(t *testing.T) {
	t.Run("declared length beyond the frame cap is a decode error", func(t *testing.T) {
		// 'T' (BINSTRING) + little-endian 0xffffffff, no payload bytes.
		body := []byte{'T', 0xff, 0xff, 0xff, 0xff}

		// The declared length itself must be refused, not merely fail later
		// with unexpected EOF while reading bytes that are not there.
		err := pickle.ParseMessage(body, func(string, float64, int64) {})
		if err == nil {
			t.Fatalf("ParseMessage accepted a BINSTRING length of 0xffffffff")
		}
		if !strings.Contains(err.Error(), "BINSTRING length 4294967295") {
			t.Errorf("ParseMessage error = %v, want a BINSTRING length rejection", err)
		}
	})

	// The same body through the receiver: the message is dropped where it
	// stands, so nothing reaches the writer and the parse goroutine survives.
	t.Run("receiver drops the rejected message", func(t *testing.T) {
		writeChan := make(chan *RowBinary.WriteBuffer, 4)
		base := &Base{}
		base.Init(zap.NewNop(), tags.DisabledTagConfig(), WriteChan(writeChan))

		base.PickleParseBytes(context.Background(), []byte{'T', 0xff, 0xff, 0xff, 0xff}, uint32(time.Now().Unix()))

		select {
		case wb := <-writeChan:
			t.Errorf("unexpected %d-byte write for a rejected message", wb.Len())
			wb.Release()
		default:
		}
	})

	// BINUNICODE carries the same kind of untrusted length field and gets the
	// same ceiling.
	t.Run("BINUNICODE length beyond the frame cap is a decode error", func(t *testing.T) {
		// 'X' (BINUNICODE) + little-endian 0x7fffffff, no payload bytes.
		body := []byte{'X', 0xff, 0xff, 0xff, 0x7f}

		err := pickle.ParseMessage(body, func(string, float64, int64) {})
		if err == nil {
			t.Fatalf("ParseMessage accepted a BINUNICODE length of 0x7fffffff")
		}
		if !strings.Contains(err.Error(), "BINUNICODE length 2147483647") {
			t.Errorf("ParseMessage error = %v, want a BINUNICODE length rejection", err)
		}
	})

	// The cap is pinned to the frame cap from above: this subtest fails if
	// MaxBinStringLen is raised past maxPickleMessageSize, so the string cap
	// can never silently grow beyond the frame that could carry the string.
	t.Run("frame cap plus one is the rejection boundary", func(t *testing.T) {
		body := []byte{'T', 0x01, 0x00, 0x00, 0x04} // 0x04000001 = frame cap + 1
		err := pickle.ParseMessage(body, func(string, float64, int64) {})
		if err == nil {
			t.Fatalf("ParseMessage accepted a BINSTRING length of frame cap + 1")
		}
		if !strings.Contains(err.Error(), "BINSTRING length 67108865") {
			t.Errorf("ParseMessage error = %v, want a BINSTRING length 67108865 rejection", err)
		}
	})

	// The cap must not break legitimate payloads: a 1 MiB BINSTRING still
	// decodes, byte for byte.
	t.Run("1 MiB payload decodes", func(t *testing.T) {
		now := uint32(time.Now().Unix())
		name := strings.Repeat("n", 1<<20)

		var msg bytes.Buffer
		msg.WriteByte('(') // list of series
		msg.WriteByte('(') // one series: name, (ts, value)
		msg.WriteByte('T')
		var lb [4]byte
		binary.LittleEndian.PutUint32(lb[:], uint32(len(name)))
		msg.Write(lb[:])
		msg.WriteString(name)
		msg.WriteByte('(')
		msg.WriteByte('J')
		var ib [4]byte
		binary.LittleEndian.PutUint32(ib[:], now)
		msg.Write(ib[:])
		msg.WriteByte('G')
		var fb [8]byte
		binary.BigEndian.PutUint64(fb[:], math.Float64bits(1.5))
		msg.Write(fb[:])
		msg.WriteString("ttl.")

		var gotLen int
		var gotTs int64
		var gotValue float64
		err := pickle.ParseMessage(msg.Bytes(), func(n string, value float64, timestamp int64) {
			gotLen = len(n)
			gotTs = timestamp
			gotValue = value
		})
		if err != nil {
			t.Fatalf("ParseMessage: %v", err)
		}
		if gotLen != len(name) {
			t.Errorf("decoded name length = %d, want %d", gotLen, len(name))
		}
		if gotTs != int64(now) || gotValue != 1.5 {
			t.Errorf("decoded point = (%d, %v), want (%d, 1.5)", gotTs, gotValue, now)
		}
	})
}

// A high-bit BINUNICODE length assembles into a negative int32; it must be
// rejected explicitly rather than slipping through as an empty string and
// surfacing later as a confusing unexpected-EOF.
func TestPickleBinunicodeNegativeLength(t *testing.T) {
	// 'X' (BINUNICODE) + little-endian 0xffffffff = -1 as int32.
	body := []byte{'X', 0xff, 0xff, 0xff, 0xff}

	err := pickle.ParseMessage(body, func(string, float64, int64) {})
	if err == nil {
		t.Fatal("ParseMessage accepted a negative BINUNICODE length")
	}
	if !strings.Contains(err.Error(), "BINUNICODE length -1") {
		t.Errorf("ParseMessage error = %v, want a negative BINUNICODE length rejection", err)
	}
}

// bytesAllocatedBy reports how many bytes fn allocates, so a hostile frame can
// be asserted on the memory it spends and not only on the error it returns.
func bytesAllocatedBy(fn func()) uint64 {
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	fn()
	runtime.ReadMemStats(&after)
	return after.TotalAlloc - before.TotalAlloc
}

// maxPickleMessageSize bounds the bytes one frame may carry, but the decoder
// turns those bytes into memory on its own terms: a run of one-byte opcodes
// that only pushes (NONE) or only memoizes (MEMOIZE, 0x94) made the decoder
// allocate 84x and 126x the input respectively, so a single legal 64 MiB frame
// with a few GiB of working set could end the process at the price of a 64 MiB
// upload. The decoder caps its per-message working set instead: stack depth,
// memo entries and total opcodes, each far above anything a real graphite
// payload reaches.
func TestPickleDecoderResourceCaps(t *testing.T) {
	const mib = 1 << 20

	// parse decodes body and reports both outcomes: the hostile frames below
	// must be decode errors, and the allocation is what tells a bounded
	// refusal from the unbounded growth this test audits.
	parse := func(body []byte) (uint64, error) {
		var err error
		alloc := bytesAllocatedBy(func() {
			err = pickle.ParseMessage(body, func(string, float64, int64) {})
		})
		return alloc, err
	}

	if testing.Short() {
		t.Skip("allocation measurements")
	}

	t.Run("a NONE run is refused, not 84x the input", func(t *testing.T) {
		// 1 MiB of 'N': 1,048,577 pushed Nones, measured at 84 MiB allocated
		// before the stack cap.
		body := append(bytes.Repeat([]byte{'N'}, mib), '.')
		alloc, err := parse(body)
		if err == nil {
			t.Fatalf("ParseMessage decoded %d NONE opcodes, allocating %.1f MiB", len(body), float64(alloc)/mib)
		}
		if !strings.Contains(err.Error(), "stack depth") {
			t.Errorf("ParseMessage error = %v, want a stack depth rejection", err)
		}
		if alloc > 12*mib {
			t.Errorf("allocated %.1f MiB for a %d-byte frame, want at most %d MiB", float64(alloc)/mib, len(body), 12)
		}
	})

	t.Run("a MEMOIZE run is refused, not 126x the input", func(t *testing.T) {
		// 'N' then just over MaxMemoEntries MEMOIZE opcodes: before the cap
		// each insert cost a fresh strconv.Itoa key (measured at 126x the
		// input), and the memo is never released before the message ends.
		const memoOps = (1 << 23) + 2
		body := make([]byte, 1, 2+memoOps)
		body[0] = 'N'
		for i := 0; i < memoOps; i++ {
			body = append(body, 0x94)
		}
		body = append(body, '.')
		alloc, err := parse(body)
		if err == nil {
			t.Fatalf("ParseMessage decoded %d MEMOIZE opcodes, allocating %.1f MiB", memoOps, float64(alloc)/mib)
		}
		if !strings.Contains(err.Error(), "memo entries") {
			t.Errorf("ParseMessage error = %v, want a memo entries rejection", err)
		}
		// the cap admits a full 64 MiB frame of real-world dense points (8 Mi
		// of memo entries, a 16-byte slice slot each); the bound is the total
		// allocated filling that table, slice growth garbage included (~790
		// MiB measured, of which ~130 MiB live at the cap), still ~8x below
		// the unbounded pre-fix growth of a 64 MiB frame
		if alloc > 1024*mib {
			t.Errorf("allocated %.1f MiB for a %d-byte frame, want at most %d MiB", float64(alloc)/mib, len(body), 1024)
		}
	})

	// The memo cap must sit above legitimate traffic: a real graphite pickle
	// costs ~3 memo entries per point, so a raised carbon frame limit (10x
	// the stock 1 MiB) carries ~500k memo entries and must decode cleanly.
	// The frame is a valid pickle list of memoized items, decoded straight
	// through og-rek (ParseMessage would additionally reject the Nones as
	// not being graphite series tuples, which is not what this pins).
	t.Run("a legitimate memo load decodes unchanged", func(t *testing.T) {
		const memoOps = 500000
		body := make([]byte, 0, 2+2*memoOps)
		body = append(body, ']')
		for i := 0; i < memoOps; i++ {
			body = append(body, 'N', 0x94, 'a')
		}
		body = append(body, '.')

		d := ogorek.NewDecoder(bytes.NewReader(body))
		if _, err := d.Decode(); err != nil {
			t.Fatalf("og-rek rejected %d legitimate memo entries: %v", memoOps, err)
		}
	})

	t.Run("an opcode budget stops container growth", func(t *testing.T) {
		// ']' then NONE+APPEND pairs: the stack stays one deep and the memo
		// stays empty, so neither of the caps above can bite; only the opcode
		// budget stops a list that grows one element per two input bytes.
		const pairs = 5<<21 + 1
		body := make([]byte, 0, 2+2*pairs)
		body = append(body, ']')
		for i := 0; i < pairs; i++ {
			body = append(body, 'N', 'a')
		}
		body = append(body, '.')
		alloc, err := parse(body)
		if err == nil {
			t.Fatalf("ParseMessage decoded %d opcodes, allocating %.1f MiB", 2*pairs, float64(alloc)/mib)
		}
		if !strings.Contains(err.Error(), "opcodes") {
			t.Errorf("ParseMessage error = %v, want an opcode count rejection", err)
		}
		// the list grows 16 bytes an element plus slice growth garbage, so the
		// run stops at ~1.2 GiB of total allocation (~0.65 GiB live at once)
		// for the 21 MiB frame that reaches the cap; unbounded before
		if alloc > 1536*mib {
			t.Errorf("allocated %.1f MiB for a %d-byte frame, want at most %d MiB", float64(alloc)/mib, len(body), 1536)
		}
	})

	// The caps must not touch legitimate traffic up to the largest frame the
	// listener accepts. The frames below are built opcode for opcode like
	// CPython's output (BINUNICODE name, BININT timestamp, BINFLOAT value, two
	// TUPLE2, a memo write after each of the three composite items, APPENDS
	// batches of 1000) for the densest shape of each pickle protocol a sender
	// plausibly uses: protocol 2 (carbon's default; LONG_BINPUT past 255 memo
	// entries, 5 bytes each) and protocol 4 (one-byte MEMOIZE and SHORT_BINUNICODE).
	// Before the memo became a slice and the caps were raised for it, a frame
	// above ~21 MiB was rejected here, dropping legitimate large batches.
	t.Run("a full 64 MiB dense graphite frame decodes", func(t *testing.T) {
		for _, c := range []struct {
			proto, nameLen int
		}{
			{2, 3}, // 39 bytes a point: the densest protocol 2 frame
			{4, 8}, // 29 bytes a point: the densest protocol 4 frame with a real name
		} {
			c := c
			t.Run("protocol "+strconv.Itoa(c.proto)+" name "+strconv.Itoa(c.nameLen), func(t *testing.T) {
				body, points := pickleDenseFrame(c.proto, c.nameLen, maxPickleMessageSize)
				if len(body) < maxPickleMessageSize-200 || len(body) > maxPickleMessageSize {
					t.Fatalf("test frame is %d bytes, want just under %d", len(body), maxPickleMessageSize)
				}

				var got int
				var lastValue float64
				err := pickle.ParseMessage(body, func(_ string, value float64, _ int64) {
					got++
					lastValue = value
				})
				if err != nil {
					t.Fatalf("ParseMessage rejected a legitimate %d-byte, %d-point frame: %v", len(body), points, err)
				}
				if got != points {
					t.Errorf("decoded %d points, want %d", got, points)
				}
				if lastValue != 1.5 {
					t.Errorf("last value = %v, want 1.5", lastValue)
				}
			})
		}
	})

	// The decoder memo is a slice for dense keys and falls back to maps for
	// everything else; every way of reaching an entry must behave as the
	// string-keyed map it replaced did.
	t.Run("memo keys keep their meaning", func(t *testing.T) {
		const mi = "J\x07\x00\x00\x00" // BININT 7
		decode := func(body string) (interface{}, error) {
			return ogorek.NewDecoder(strings.NewReader(body)).Decode()
		}
		for _, c := range []struct {
			name, body string
			want       interface{} // nil: must fail
		}{
			{"sparse BINPUT then BINGET", mi + "q\xff" + "0" + "h\xff.", int64(7)},
			{"huge LONG_BINPUT index", mi + "r\xff\xff\xff\xff" + "0" + "j\xff\xff\xff\xff.", int64(7)},
			{"MEMOIZE counts entries, not the highest key", mi + "q\x05" + "\x94" + "0" + "h\x01.", int64(7)},
			{"BINPUT overwrites in place", mi + "q\x00" + "0" + "K\x09q\x00" + "0" + "h\x00.", int64(9)},
			{"dense entry survives a later sparse one", mi + "q\x00" + "q\x03" + "0" + "h\x00.", int64(7)},
			{"sparse key becomes dense", mi + "q\x01" + "K\x09q\x00" + "0" + "h\x01.", int64(7)},
			{"text PUT shares a slot with BINPUT", mi + "p0\n" + "0" + "h\x00.", int64(7)},
			{"text GET reads a BINPUT slot", mi + "q\x00" + "0" + "g0\n.", int64(7)},
			{"text keys are matched literally", mi + "pabc\n" + "0" + "gabc\n.", int64(7)},
			{"01 is not 1", mi + "p01\n" + "0" + "g1\n.", nil},
			{"1 is not 01", mi + "q\x01" + "0" + "g01\n.", nil},
			{"missing key", mi + "q\x00" + "0" + "h\x01.", nil},
			{"negative text key", mi + "p-1\n" + "0" + "g-1\n.", int64(7)},
		} {
			got, err := decode(c.body)
			switch {
			case c.want == nil && err == nil:
				t.Errorf("%s: decoded %v, want a key error", c.name, got)
			case c.want != nil && err != nil:
				t.Errorf("%s: %v", c.name, err)
			case c.want != nil && got != c.want:
				t.Errorf("%s: got %v, want %v", c.name, got, c.want)
			}
		}

		// a hostile index must not size an allocation
		alloc := bytesAllocatedBy(func() {
			decode(mi + "r\xff\xff\xff\xff" + "0" + "j\xff\xff\xff\xff.")
		})
		if alloc > 1<<20 {
			t.Errorf("LONG_BINPUT 0xffffffff allocated %d bytes, want a few KiB", alloc)
		}
	})

	// A real graphite payload of a few thousand points sits orders of magnitude below every cap.
	t.Run("a real-world graphite payload decodes unchanged", func(t *testing.T) {
		const points = 5000
		now := uint32(time.Now().Unix())

		var msg bytes.Buffer
		msg.WriteByte('(')
		for i := 0; i < points; i++ {
			pickleSeries(&msg, "servers.host_"+strconv.Itoa(i)+".cpu.user", now, float64(i))
		}
		msg.WriteString("l.")

		var got int
		var lastName string
		var lastValue float64
		err := pickle.ParseMessage(msg.Bytes(), func(name string, value float64, _ int64) {
			got++
			lastName = name
			lastValue = value
		})
		if err != nil {
			t.Fatalf("ParseMessage on a %d-point payload: %v", points, err)
		}
		if got != points {
			t.Errorf("decoded %d points, want %d", got, points)
		}
		if lastName != "servers.host_"+strconv.Itoa(points-1)+".cpu.user" || lastValue != float64(points-1) {
			t.Errorf("last point = (%q, %v), want (%q, %d)", lastName, lastValue,
				"servers.host_"+strconv.Itoa(points-1)+".cpu.user", points-1)
		}
	})
}

// pickleDenseFrame builds a graphite pickle of dense (name, (ts, value))
// points, as close to CPython's pickle.dumps(list, protocol) as the decoder can
// tell, until it is just under limit bytes. It returns the frame and the number
// of points in it.
func pickleDenseFrame(proto, nameLen, limit int) ([]byte, int) {
	var b bytes.Buffer
	b.Grow(limit)
	b.Write([]byte{0x80, byte(proto)})
	memo := 0
	put := func() {
		switch {
		case proto >= 4:
			b.WriteByte(0x94) // MEMOIZE
		case memo < 256:
			b.Write([]byte{'q', byte(memo)})
		default:
			b.WriteByte('r')
			var x [4]byte
			binary.LittleEndian.PutUint32(x[:], uint32(memo))
			b.Write(x[:])
		}
		memo++
	}
	if proto >= 4 {
		b.Write([]byte{0x95, 0, 0, 0, 0, 0, 0, 0, 0}) // FRAME, length patched below
	}
	b.WriteByte(']')
	put()

	name := bytes.Repeat([]byte{'a'}, nameLen)
	var tsb [4]byte
	binary.LittleEndian.PutUint32(tsb[:], 1700000000)
	var fb [8]byte
	binary.BigEndian.PutUint64(fb[:], math.Float64bits(1.5))

	points := 0
	for b.Len() < limit-100 {
		if points%1000 == 0 { // CPython batches APPENDS by 1000
			if points > 0 {
				b.WriteByte('e')
			}
			b.WriteByte('(')
		}
		if proto >= 4 {
			b.Write([]byte{0x8c, byte(nameLen)}) // SHORT_BINUNICODE
		} else {
			var lb [4]byte
			binary.LittleEndian.PutUint32(lb[:], uint32(nameLen))
			b.WriteByte('X')
			b.Write(lb[:])
		}
		b.Write(name)
		put()
		b.WriteByte('J')
		b.Write(tsb[:])
		b.WriteByte('G')
		b.Write(fb[:])
		b.WriteByte(0x86) // TUPLE2
		put()
		b.WriteByte(0x86)
		put()
		points++
	}
	b.WriteString("e.")

	out := b.Bytes()
	if proto >= 4 {
		binary.LittleEndian.PutUint64(out[3:], uint64(len(out)-11))
	}
	return out, points
}
