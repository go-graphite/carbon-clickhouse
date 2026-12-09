package receiver

import (
	"bytes"
	"context"
	"encoding/binary"
	"math"
	"strings"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/tags"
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

// An oversized name followed by another series in the same message must not
// crash the parser; the oversized one is counted as an error and the next
// one is still written.
func TestPickleOversizedNameThenNext(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 4)
	base := &Base{}
	base.Init(zap.NewNop(), tags.DisabledTagConfig(), WriteChan(writeChan))

	now := uint32(time.Now().Unix())
	var msg bytes.Buffer
	msg.WriteByte('(')
	pickleSeries(&msg, strings.Repeat("x", RowBinary.WriteBufferSize), now, 1)
	pickleSeries(&msg, "a.b", now, 2)
	msg.WriteString("l.")

	base.PickleParseBytes(context.Background(), msg.Bytes(), now)

	if got := base.stat.errors; got != 1 {
		t.Errorf("errors = %d, want 1", got)
	}
	select {
	case wb := <-writeChan:
		if !bytes.Contains(wb.Bytes(), []byte("a.b")) {
			t.Errorf("a.b not written")
		}
		wb.Release()
	default:
		t.Errorf("nothing written")
	}
}

// A malformed message counts as an error.
func TestPickleMalformedCountsError(t *testing.T) {
	base := &Base{}
	base.Init(zap.NewNop(), tags.DisabledTagConfig(), WriteChan(make(chan *RowBinary.WriteBuffer, 1)))
	base.PickleParseBytes(context.Background(), []byte("not a pickle"), uint32(time.Now().Unix()))
	if got := base.stat.errors; got != 1 {
		t.Errorf("errors = %d, want 1", got)
	}
}
