package receiver

import (
	"bytes"
	"context"
	"fmt"
	"net"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/RowBinary/reader"
	"github.com/lomik/carbon-clickhouse/helper/tags"
	"github.com/lomik/carbon-clickhouse/helper/tests"
	"github.com/msaf1980/go-stringutils"
)

func TestTCPLongLine(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer)
	address, err := tests.GetFreeTCPPort("")
	if err != nil {
		t.Fatal(err)
	}

	tcp, err := New(
		"tcp://"+address,
		tags.DisabledTagConfig(),
		ParseThreads(2),
		WriteChan(writeChan),
		DropFuture(uint32(0)),
		DropPast(uint32(0)),
		DropLongerThan(0),
		ReadTimeout(uint32(0)),
	)
	if err != nil {
		t.Fatal(err)
	}

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	var collected int64
	go func() {
		defer wg.Done()
		for {
			select {
			case b := <-writeChan:
				atomic.AddInt64(&collected, 1)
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
	defer conn.Close()

	bufSize := len(GetBuffer().Body)
	var longLine bytes.Buffer
	longLine.Grow(bufSize*2 + 128)
	longLine.WriteString(strings.Repeat("a", bufSize*2))
	longLine.WriteString("\n")
	longLine.WriteString("test.metric.longline1 42.0 ")
	longLine.WriteString(fmt.Sprint(time.Now().Unix()))
	longLine.WriteString("\n")

	if _, err = conn.Write(longLine.Bytes()); err != nil {
		tcp.Stop()
		cancel()
		t.Fatal(err)
	}

	time.Sleep(500 * time.Millisecond)

	if err = conn.Close(); err != nil {
		tcp.Stop()
		cancel()
		t.Fatal(err)
	}

	time.Sleep(500 * time.Millisecond)

	cancel()
	tcp.Stop()
	wg.Wait()

	// The oversized line (bufSize*2 'a's up to the first \n) is dropped,
	// but the data after \n (test.metric.longline1) is preserved
	if collected != 1 {
		t.Errorf("expected 1 input from writeChan (oversized line dropped, remainder preserved), got %d", collected)
	}
}

// TestTCPLongLineThenEOF sends 300 KB (more than the 256 KB receive buffer)
// without a newline and closes the write side. The drain loop must stop on
// EOF: the connection handler returns, the drop is counted once, nothing is
// forwarded, and the receiver keeps serving the next connection.
func TestTCPLongLineThenEOF(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 8)
	address, err := tests.GetFreeTCPPort("")
	if err != nil {
		t.Fatal(err)
	}

	tcp, err := New(
		"tcp://"+address,
		tags.DisabledTagConfig(),
		ParseThreads(2),
		WriteChan(writeChan),
		DropFuture(uint32(0)),
		DropPast(uint32(0)),
		DropLongerThan(0),
		ReadTimeout(uint32(0)),
	)
	if err != nil {
		t.Fatal(err)
	}
	defer tcp.Stop()

	conn, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		t.Fatal(err)
	}

	oversized := bytes.Repeat([]byte("a"), 300*1024) // > len(GetBuffer().Body)
	if _, err = conn.Write(oversized); err != nil {
		conn.Close()
		t.Fatal(err)
	}
	tcpConn, ok := conn.(*net.TCPConn)
	if !ok {
		conn.Close()
		t.Fatal("dial did not return a *net.TCPConn")
	}
	if err = tcpConn.CloseWrite(); err != nil {
		conn.Close()
		t.Fatal(err)
	}

	// Stat() resets counters on every call, so sum the drop counter over
	// all snapshots; "active" is a gauge and shows when the handler is done.
	stats := map[string]float64{}
	var dropped float64
	deadline := time.Now().Add(5 * time.Second)
	for {
		stats = map[string]float64{}
		tcp.Stat(func(metric string, value float64) {
			stats[metric] = value
		})
		dropped += stats["bufferExceededDropped"]
		if dropped == 1 && stats["active"] == 0 {
			break
		}
		if time.Now().After(deadline) {
			conn.Close()
			t.Fatalf("connection handler did not finish within 5s, last stats: %+v", stats)
		}
		time.Sleep(20 * time.Millisecond)
	}

	// Nothing from the oversized line may reach the parser.
	select {
	case b := <-writeChan:
		b.Release()
		t.Fatal("oversized line was forwarded to writeChan")
	case <-time.After(200 * time.Millisecond):
	}

	// A second connection still delivers its point.
	conn2, err := net.DialTimeout("tcp", address, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn2.Close()

	var sb stringutils.Builder
	ts := uint32(time.Now().Unix())
	pointToBuf(&sb, &reader.Point{Path: "a.b", Value: 1.0, Timestamp: ts})
	if _, err = conn2.Write(sb.Bytes()); err != nil {
		t.Fatal(err)
	}

	b := recvWriteBuffer(t, writeChan, 2*time.Second)
	verifyIndexUploaded(t, bytes.NewReader(b.Bytes()), []reader.Point{
		{Path: "a.b", Value: 1.0, Timestamp: ts, Days: RowBinary.TimestampToDays(ts)},
	}, 0, uint32(time.Now().Unix()))
	b.Release()
}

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
			Days:      RowBinary.TimestampToDays(1559465760),
		},
		{
			Path:      "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			Value:     2.0,
			Timestamp: 1559465800,
			Days:      RowBinary.TimestampToDays(1559465760),
		},
		{
			Path:      "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			Value:     2.0,
			Timestamp: 1559465800,
			Days:      RowBinary.TimestampToDays(1559465760),
		},
		{
			// next day
			Path:      "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			Value:     1.0,
			Timestamp: 1662098177,
			Days:      RowBinary.TimestampToDays(1662098177),
		},
		{
			// tagged metric
			Path:      "errors?app=carbon-clickhouse&scope=tcp",
			Value:     1.0,
			Timestamp: 1662098177,
			Days:      RowBinary.TimestampToDays(1662098177),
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
		Days:      RowBinary.TimestampToDays(1662098177),
	}
	pointToBuf(&sb, &points_part3)

	points_part4 := []reader.Point{
		{
			Path:      "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			Value:     1.1,
			Timestamp: 1559465761,
			Days:      RowBinary.TimestampToDays(1559465760),
		},
		{
			Path:      "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			Value:     2.1,
			Timestamp: 1559465801,
			Days:      RowBinary.TimestampToDays(1559465760),
		},
		{
			Path:      "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			Value:     2.1,
			Timestamp: 1559465801,
			Days:      RowBinary.TimestampToDays(1559465760),
		},
		{
			// next day
			Path:      "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			Value:     1.1,
			Timestamp: 1662098178,
			Days:      RowBinary.TimestampToDays(1662098177),
		},
		{
			// tagged metric
			Path:      "errors?app=carbon-clickhouse&scope=tcp",
			Value:     1.1,
			Timestamp: 1662098178,
			Days:      RowBinary.TimestampToDays(1662098177),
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
