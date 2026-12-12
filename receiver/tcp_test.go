package receiver

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"net"
	"runtime"
	"runtime/pprof"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/RowBinary/reader"
	"github.com/lomik/carbon-clickhouse/helper/tags"
	"github.com/lomik/carbon-clickhouse/helper/tests"
	"github.com/msaf1980/go-stringutils"
)

func TestTCP(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer)
	address, err := tests.GetFreeTCPPort("")
	if err != nil {
		t.Fatal(err)
	}

	tcp, err := New(
		"tcp://"+address,
		tags.DisabledTagConfig(),
		ParseThreads(runtime.GOMAXPROCS(-1)*2),
		WriteChan(writeChan),
		DropFuture(uint32(0)),
		DropPast(uint32(0)),
		DropLongerThan(0),
		ReadTimeout(uint32(120)),
	)
	if err != nil {
		t.Fatal(err)
	}

	var sb stringutils.Builder

	now := uint32(time.Now().Unix())

	points_part1 := []reader.Point{
		{
			Path:      "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			Value:     1.0,
			Timestamp: 1559465760,
			Days:      18049,
		},
		{
			Path:      "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			Value:     2.0,
			Timestamp: 1559465800,
			Days:      18049,
		},
		{
			Path:      "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			Value:     2.0,
			Timestamp: 1559465800,
			Days:      18049,
		},
		{
			// next day
			Path:      "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			Value:     1.0,
			Timestamp: 1662098177,
			Days:      19237,
		},
		{
			// tagged metric
			Path:      "errors?app=carbon-clickhouse&scope=tcp",
			Value:     1.0,
			Timestamp: 1662098177,
			Days:      19237,
		},
	}
	for _, p := range points_part1 {
		pointToBuf(&sb, &p)
	}

	points_part2 := "carbon.age"
	sb.WriteString(points_part2)

	bytes1 := append([]byte{}, sb.Bytes()...)
	sb.Reset()

	// send after 1 sec delay, so increment version
	points_part3 := reader.Point{
		Path:      "nts.carbon-clickhouse.udp.receiver.errors",
		Value:     2.0,
		Timestamp: 1662098177,
		Days:      19237,
	}
	pointToBuf(&sb, &points_part3)

	points_part4 := []reader.Point{
		{
			Path:      "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			Value:     1.1,
			Timestamp: 1559465761,
			Days:      18049,
		},
		{
			Path:      "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			Value:     2.1,
			Timestamp: 1559465801,
			Days:      18049,
		},
		{
			Path:      "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			Value:     2.1,
			Timestamp: 1559465801,
			Days:      18049,
		},
		{
			// next day
			Path:      "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			Value:     1.1,
			Timestamp: 1662098178,
			Days:      19237,
		},
		{
			// tagged metric
			Path:      "errors?app=carbon-clickhouse&scope=tcp",
			Value:     1.1,
			Timestamp: 1662098178,
			Days:      19237,
		},
	}
	for _, p := range points_part4 {
		pointToBuf(&sb, &p)
	}

	wantPoints := append([]reader.Point{}, points_part1...)
	wantPoints = append(wantPoints, reader.Point{
		Path:      points_part2 + points_part3.Path,
		Value:     points_part3.Value,
		Timestamp: points_part3.Timestamp,
		Days:      points_part3.Days,
		Version:   points_part3.Version,
	})
	wantPoints = append(wantPoints, points_part4...)

	// simulate writer
	var rawBuf bytes.Buffer
	rawBuf.Grow(524288)
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case b := <-writeChan:
				rawBuf.Write(b.Bytes())
				b.Release()
			case <-ctx.Done():
				return
			}
		}
	}()

	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		tcp.Stop()
		cancel()
		t.Fatal(err)
	}

	conn.SetDeadline(time.Now().Add(time.Second))
	if _, err = conn.Write(bytes1); err != nil {
		conn.Close()
		tcp.Stop()
		cancel()
		t.Fatal(err)
	}

	time.Sleep(time.Second)

	conn.SetDeadline(time.Now().Add(time.Second))
	if _, err = conn.Write(sb.Bytes()); err != nil {
		conn.Close()
		tcp.Stop()
		cancel()
		t.Fatal(err)
	}

	if err = conn.Close(); err != nil {
		tcp.Stop()
		cancel()
		t.Fatal(err)
	}
	time.Sleep(100 * time.Millisecond)
	tcp.Stop()
	cancel()
	wg.Wait()

	verifyIndexUploaded(t, &rawBuf, wantPoints, now, uint32(time.Now().Unix()))
}

// TestStopReturnsWhileSendersParked guards the parseChan hand-off against the
// shutdown hang from the security audit (receiver/parse-chan-unbuffered-send):
// the parse threads return as soon as the receiver context is cancelled, so a
// handler parked on the unbuffered send must be released by that context
// instead of waiting for a consumer that will never come.
func TestStopReturnsWhileSendersParked(t *testing.T) {
	// No parse thread at all: nothing ever receives parseChan, so a handler
	// that read one line is parked on the hand-off and only cancellation can
	// release it.
	t.Run("no parse thread", func(t *testing.T) {
		address, err := tests.GetFreeTCPPort("")
		if err != nil {
			t.Fatal(err)
		}
		rcv, err := New(
			"tcp://"+address,
			tags.DisabledTagConfig(),
			ParseThreads(0),
			WriteChan(make(chan *RowBinary.WriteBuffer, 16)),
			DropFuture(uint32(0)),
			DropPast(uint32(0)),
			DropLongerThan(0),
		)
		if err != nil {
			t.Fatal(err)
		}

		conn, err := net.DialTimeout("tcp", address, time.Second)
		if err != nil {
			t.Fatal(err)
		}
		defer conn.Close()

		line := fmt.Sprintf("a.b 1 %d\n", time.Now().Unix())
		if _, err = conn.Write([]byte(line)); err != nil {
			t.Fatal(err)
		}

		// Do not Stop before the handler is provably parked on the hand-off:
		// closing the socket earlier would end it through a read error and
		// the test would pass even with a bare send.
		waitParked(t, "(*TCP).HandleConnection(")

		stopDone := make(chan struct{})
		go func() {
			rcv.Stop()
			close(stopDone)
		}()

		select {
		case <-stopDone:
		case <-time.After(3 * time.Second):
			t.Fatal("Stop() did not return within 3s: a handler is parked on the parseChan send")
		}
	})

	// Production settings: one parse thread, eight streaming connections and a
	// writer that holds each buffer for 2 ms, so senders are still queued when
	// the parse thread exits on cancellation.
	t.Run("streaming connections at production settings", func(t *testing.T) {
		const (
			iterations = 10
			conns      = 8
			watchdog   = 3 * time.Second
		)

		for i := 0; i < iterations; i++ {
			writeChan := make(chan *RowBinary.WriteBuffer)
			writerDone := make(chan struct{})
			var writer sync.WaitGroup
			writer.Add(1)
			go func() {
				defer writer.Done()
				for {
					select {
					case wb := <-writeChan:
						time.Sleep(2 * time.Millisecond)
						wb.Release()
					case <-writerDone:
						return
					}
				}
			}()

			address, err := tests.GetFreeTCPPort("")
			if err != nil {
				t.Fatal(err)
			}
			rcv, err := New(
				"tcp://"+address,
				tags.DisabledTagConfig(),
				ParseThreads(1),
				WriteChan(writeChan),
				DropFuture(uint32(0)),
				DropPast(uint32(0)),
				DropLongerThan(0),
			)
			if err != nil {
				t.Fatal(err)
			}

			line := fmt.Appendf(nil, "a.b.c 1 %d\n", time.Now().Unix())
			active := make([]net.Conn, 0, conns)
			var senders sync.WaitGroup
			for j := 0; j < conns; j++ {
				conn, err := net.DialTimeout("tcp", address, time.Second)
				if err != nil {
					t.Fatal(err)
				}
				active = append(active, conn)
				senders.Add(1)
				go func(conn net.Conn) {
					defer senders.Done()
					for {
						if _, err := conn.Write(line); err != nil {
							return
						}
					}
				}(conn)
			}

			time.Sleep(300 * time.Millisecond)

			stopDone := make(chan struct{})
			go func() {
				rcv.Stop()
				close(stopDone)
			}()

			select {
			case <-stopDone:
			case <-time.After(watchdog):
				t.Fatalf("iteration %d: Stop() did not return within %s", i, watchdog)
			}

			for _, c := range active {
				c.Close()
			}
			senders.Wait()
			close(writerDone)
			writer.Wait()
		}
	})
}

// TestUDPStopReturnsWhileReceiveWorkerParked pins the same shutdown contract
// for the UDP receiver: with no parse thread, a datagram parks the receive
// worker on the parseChan hand-off, and Stop must still return — the cancel
// arm added next to that send is load-bearing.
func TestUDPStopReturnsWhileReceiveWorkerParked(t *testing.T) {
	rcv, err := New(
		"udp://127.0.0.1:0",
		tags.DisabledTagConfig(),
		ParseThreads(0),
		WriteChan(make(chan *RowBinary.WriteBuffer, 16)),
		DropFuture(uint32(0)),
		DropPast(uint32(0)),
		DropLongerThan(0),
	)
	if err != nil {
		t.Fatal(err)
	}

	addr := rcv.(*UDP).Addr().(*net.UDPAddr)
	conn, err := net.DialTimeout("udp", addr.String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	// one datagram parks the receive worker on the hand-off
	line := fmt.Sprintf("a.b 1 %d\n", time.Now().Unix())
	if _, err = conn.Write([]byte(line)); err != nil {
		t.Fatal(err)
	}

	// Only Stop once the worker is provably parked on the hand-off (see
	// waitParked), not after a guessed settle time.
	waitParked(t, "(*UDP).receiveWorker(")

	stopDone := make(chan struct{})
	go func() {
		rcv.Stop()
		close(stopDone)
	}()

	select {
	case <-stopDone:
	case <-time.After(3 * time.Second):
		t.Fatal("udp: Stop() did not return within 3s (receiveWorker parked on parseChan)")
	}
}

// TestPickleStopReturnsWhileSenderParked pins the same shutdown contract for
// the pickle receiver: its HandleConnection hands frames to the parse
// goroutines on the same unbuffered channel, so with no parse thread a
// one-point frame parks the handler and Stop must still return.
func TestPickleStopReturnsWhileSenderParked(t *testing.T) {
	address, err := tests.GetFreeTCPPort("")
	if err != nil {
		t.Fatal(err)
	}
	rcv, err := New(
		"pickle://"+address,
		tags.DisabledTagConfig(),
		ParseThreads(0),
		WriteChan(make(chan *RowBinary.WriteBuffer, 16)),
		DropFuture(uint32(0)),
		DropPast(uint32(0)),
	)
	if err != nil {
		t.Fatal(err)
	}

	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()

	if _, err = conn.Write(pickleFrame(picklePoint("a.b", uint32(time.Now().Unix()), 1.5))); err != nil {
		t.Fatal(err)
	}

	waitParked(t, "(*Pickle).HandleConnection(")

	stopDone := make(chan struct{})
	go func() {
		rcv.Stop()
		close(stopDone)
	}()

	select {
	case <-stopDone:
	case <-time.After(3 * time.Second):
		t.Fatal("pickle: Stop() did not return within 3s (handler parked on parseChan)")
	}
}

// waitParked polls the goroutine dump until a goroutine whose frame contains
// fn is blocked in a channel send or select, which is where the parseChan
// hand-off parks it (a bare send shows as "chan send", the cancellable one as
// "select"). All other blocking points of these loops are network reads
// ("IO wait"), so the state cannot be reached any other way. parseChan is
// unbuffered and no parse thread runs, so once parked the goroutine stays
// there until cancelled: Stop is then exercised against a real parked sender
// with no timing assumption.
func waitParked(t *testing.T, fn string) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for time.Now().Before(deadline) {
		var buf bytes.Buffer
		pprof.Lookup("goroutine").WriteTo(&buf, 2)
		for _, g := range strings.Split(buf.String(), "\n\n") {
			head, _, _ := strings.Cut(g, "\n")
			if strings.Contains(g, fn) &&
				(strings.HasPrefix(head[strings.Index(head, "[")+1:], "chan send") ||
					strings.HasPrefix(head[strings.Index(head, "[")+1:], "select")) {
				return
			}
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("no goroutine parked on the hand-off in %s", fn)
}

// pickleFrame prefixes payload with a 4-byte big-endian length, as expected
// by the pickle receiver.
func pickleFrame(payload []byte) []byte {
	frame := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(frame, uint32(len(payload)))
	copy(frame[4:], payload)
	return frame
}

// picklePoint encodes [((name, (ts, value)),)] as a Python pickle stream,
// which is what graphite sends to the pickle receiver.
func picklePoint(name string, ts uint32, value float64) []byte {
	var b bytes.Buffer
	b.WriteByte('(') // mark for the outer list
	b.WriteByte('(') // mark for the series
	b.WriteByte('U')
	b.WriteByte(byte(len(name)))
	b.WriteString(name)
	b.WriteByte('(') // mark for the point tuple
	var ib [4]byte
	binary.LittleEndian.PutUint32(ib[:], ts)
	b.WriteByte('J')
	b.Write(ib[:])
	b.WriteByte('G')
	var fb [8]byte
	binary.BigEndian.PutUint64(fb[:], math.Float64bits(value))
	b.Write(fb[:])
	b.WriteByte('t') // (ts, value)
	b.WriteByte('t') // (name, (ts, value))
	b.WriteByte('l') // [series]
	b.WriteByte('.') // stop
	return b.Bytes()
}
