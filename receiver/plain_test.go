package receiver

import (
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"regexp"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.uber.org/zap"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/tags"
)

func BenchmarkPlainParseBuffer(b *testing.B) {
	out := make(chan *RowBinary.WriteBuffer, 1)

	now := time.Now().Unix()

	msg := fmt.Sprintf("carbon.agents.localhost.cache.size 1412351 %d\n", now)
	buf := GetBuffer()
	buf.Time = uint32(now)
	for i := 0; i < 50; i++ {
		buf.Write([]byte(msg))
	}

	msg2 := fmt.Sprintf("carbon.agents.server.udp.received 42 %d\n", now)
	buf2 := GetBuffer()
	buf2.Time = uint32(now)
	for i := 0; i < 50; i++ {
		buf2.Write([]byte(msg2))
	}

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case b := <-out:
				b.Release()
			case <-ctx.Done():
				return
			}
		}
	}()

	b.ResetTimer()

	base := &Base{writeChan: out}
	var tagBuf tags.GraphiteBuf
	tagBuf.Resize(128, 4096)

	for i := 0; i < b.N; i += 100 {
		base.PlainParseBuffer(context.Background(), buf, &tagBuf)
		base.PlainParseBuffer(context.Background(), buf2, &tagBuf)
	}

	b.StopTimer()
	cancel()
}

func BenchmarkPlainParseBufferTagged(b *testing.B) {
	out := make(chan *RowBinary.WriteBuffer, 1)

	now := time.Now().Unix()

	msg := fmt.Sprintf("cpu.loadavg;env=test2;host=host1;env=test 21.4 %d\n", now)
	buf := GetBuffer()
	buf.Time = uint32(now)
	for i := 0; i < 50; i++ {
		buf.Write([]byte(msg))
	}

	msg2 := fmt.Sprintf("cpu.loadavg;env=test;host=host1 13 %d\n", now)
	buf2 := GetBuffer()
	buf2.Time = uint32(now)
	for i := 0; i < 50; i++ {
		buf2.Write([]byte(msg2))
	}

	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case b := <-out:
				b.Release()
			case <-ctx.Done():
				return
			}
		}
	}()

	b.ResetTimer()

	base := &Base{writeChan: out}
	var tagBuf tags.GraphiteBuf
	tagBuf.Resize(128, 4096)

	for i := 0; i < b.N; i += 100 {
		base.PlainParseBuffer(context.Background(), buf, &tagBuf)
		base.PlainParseBuffer(context.Background(), buf2, &tagBuf)
	}

	b.StopTimer()
	cancel()
}

func TestRemoveDoubleDot(t *testing.T) {
	table := [](struct {
		input    string
		expected string
	}){
		{"", ""},
		{".....", "."},
		{"hello.world", "hello.world"},
		{"hello..world", "hello.world"},
		{"..hello..world..", ".hello.world."},
	}

	for _, p := range table {
		t.Run(p.input, func(b *testing.T) {
			v := RemoveDoubleDot([]byte(p.input))
			if string(v) != p.expected {
				t.Fatalf("%#v != %#v", string(v), p.expected)
			}
		})
	}
}

func BenchmarkRemoveDoubleDot(b *testing.B) {
	benchmarks := []string{
		"hello.world",
		"hello..world",
		"..hello..world..",
		"hello.world.lon.metric.with..dots",
		"hello.world.lon.metric.without.dots",
	}

	for _, bm := range benchmarks {
		b.Run(bm, func(b *testing.B) {
			input := []byte(bm)
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				_ = RemoveDoubleDot(input)
			}
		})
	}
}

func TestPlainParseLine(t *testing.T) {
	now := uint32(time.Now().Unix())

	table := [](struct {
		b         string
		name      string
		value     float64
		timestamp uint32
	}){
		{b: "42"},
		{b: ""},
		{b: "\n"},
		{b: "metric..name 42 \n"},
		{b: "metric..name 42"},
		{b: "metric.name 42 a1422642189\n"},
		{b: "metric.name 42a 1422642189\n"},
		{b: "metric.name NaN 1422642189\n"},
		{b: "metric.name 42 NaN\n"},
		{"metric.name -42.76 1422642189\n", "metric.name", -42.76, 1422642189},
		{"metric.name 42.15 1422642189\n", "metric.name", 42.15, 1422642189},
		{"metric..name 42.15 1422642189\n", "metric.name", 42.15, 1422642189},
		{"metric...name 42.15 1422642189\n", "metric.name", 42.15, 1422642189},
		{"metric.name 42.15 1422642189\r\n", "metric.name", 42.15, 1422642189},
		{"metric.name;tag=value;k=v 42.15 1422642189\r\n", "metric.name?k=v&tag=value", 42.15, 1422642189},
		{"metric..name 42.15 -1\n", "metric.name", 42.15, now},
		{"cpu.loadavg;env=test2;host=host1;env=test 21.4 1422642189\n", "cpu.loadavg?env=test&host=host1", 21.4, 1422642189},
		{"cpu.loadavg~ 21.4 1422642189\n", "cpu.loadavg~", 21.4, 1422642189},
		{"cpu.loadavg~;env=test2;host=host1;env=test 21.4 1422642189\n", "cpu.loadavg~?env=test&host=host1", 21.4, 1422642189},
	}

	base := &Base{}
	var tagBuf tags.GraphiteBuf
	tagBuf.Resize(128, 4096)

	for _, p := range table {
		name, value, timestamp, err := base.PlainParseLine([]byte(p.b), now, &tagBuf)
		if p.name == "" {
			// expected error
			if err == nil {
				t.Fatal("error expected")
			}
		} else {
			if string(name) != p.name {
				t.Fatalf("%#v != %#v", string(name), p.name)
			}
			if value != p.value {
				t.Fatalf("%#v != %#v", value, p.value)
			}
			if timestamp != p.timestamp {
				t.Fatalf("%d != %d", timestamp, p.timestamp)
			}
		}
	}

	tableWithValidation := [](struct {
		b         string
		name      string
		value     float64
		timestamp uint32
	}){
		{b: "42"},
		{b: ""},
		{b: "\n"},
		{b: "metric..name 42 \n"},
		{b: "metric..name 42"},
		{b: "metric.name 42 a1422642189\n"},
		{b: "metric.name 42a 1422642189\n"},
		{b: "metric.name NaN 1422642189\n"},
		{b: "metric.name 42 NaN\n"},
		{"metric.name -42.76 1422642189\n", "metric.name", -42.76, 1422642189},
		{"metric.name 42.15 1422642189\n", "metric.name", 42.15, 1422642189},
		{"metric..name 42.15 1422642189\n", "metric.name", 42.15, 1422642189},
		{"metric...name 42.15 1422642189\n", "metric.name", 42.15, 1422642189},
		{"metric.name 42.15 1422642189\r\n", "metric.name", 42.15, 1422642189},
		{"metric.name;tag=value;k=v 42.15 1422642189\r\n", "metric.name?k=v&tag=value", 42.15, 1422642189},
		{"metric..name 42.15 -1\n", "metric.name", 42.15, now},
		{"cpu.loadavg;env=test2;host=host1;env=test 21.4 1422642189\n", "cpu.loadavg?env=test&host=host1", 21.4, 1422642189},

		// Additional test cases for validation
		// Test invalid characters in metric names
		{b: "metric@name 42.15 1422642189\n"},
		{b: "metric#name 42.15 1422642189\n"},
		{b: "metric$name 42.15 1422642189\n"},
		{b: "metric%name 42.15 1422642189\n"},
		{b: "metric&name 42.15 1422642189\n"},
		{b: "metric*name 42.15 1422642189\n"},
		{b: "metric!name 42.15 1422642189\n"},
		{b: "metric name 42.15 1422642189\n"},  // space in metric name
		{b: "metric\tname 42.15 1422642189\n"}, // tab in metric name
		{b: "metric[name] 42.15 1422642189\n"},
		{b: "metric{name} 42.15 1422642189\n"},
		{b: "metric(name) 42.15 1422642189\n"},
		{b: "metric/name 42.15 1422642189\n"},
		{b: "metric\\name 42.15 1422642189\n"},
		{b: "metric|name 42.15 1422642189\n"},
		{b: "metric?name 42.15 1422642189\n"},
		{b: "metric<name> 42.15 1422642189\n"},
		{b: "metric'name' 42.15 1422642189\n"},
		{b: "metric\"name\" 42.15 1422642189\n"},

		// Test valid characters that should pass
		{"metric-name 42.15 1422642189\n", "metric-name", 42.15, 1422642189},
		{"metric_name 42.15 1422642189\n", "metric_name", 42.15, 1422642189},
		{"metric:name 42.15 1422642189\n", "metric:name", 42.15, 1422642189},
		{"metric.sub.name 42.15 1422642189\n", "metric.sub.name", 42.15, 1422642189},
		{"metric-123_test:data 42.15 1422642189\n", "metric-123_test:data", 42.15, 1422642189},

		// Test invalid characters in tags
		{b: "metric.name;tag@=value 42.15 1422642189\n"},
		{b: "metric.name;tag=val@ue 42.15 1422642189\n"},
		{b: "metric.name;t ag=value 42.15 1422642189\n"},
		{b: "metric.name;tag=val ue 42.15 1422642189\n"},
		{b: "metric.name;tag#key=value 42.15 1422642189\n"},
		{b: "metric.name;tag=value! 42.15 1422642189\n"},
		{b: "metric.name;tag=value;key=val*ue 42.15 1422642189\n"},
		{b: "metric.name;tag=value;k ey=value 42.15 1422642189\n"},
		{b: "metric.name;tag=value;key=val\tue 42.15 1422642189\n"},
		{b: "metric.name;tag=value;key=val\nue 42.15 1422642189\n"},

		// Test valid tags that should pass
		{"metric.name;env=prod 42.15 1422642189\n", "metric.name?env=prod", 42.15, 1422642189},
		{"metric.name;env=prod;region=us-east-1 42.15 1422642189\n", "metric.name?env=prod&region=us-east-1", 42.15, 1422642189},
		{"metric.name;tag-name=tag-value 42.15 1422642189\n", "metric.name?tag-name=tag-value", 42.15, 1422642189},
		{"metric.name;tag_name=tag_value 42.15 1422642189\n", "metric.name?tag_name=tag_value", 42.15, 1422642189},
		{"metric.name;tag:name=tag:value 42.15 1422642189\n", "metric.name?tag%3Aname=tag%3Avalue", 42.15, 1422642189},
		{"metric.name;tag.name=tag.value 42.15 1422642189\n", "metric.name?tag.name=tag.value", 42.15, 1422642189},

		// Test edge cases with multiple invalid characters
		{b: "metric@#$%name 42.15 1422642189\n"},
		{b: "metric.name;tag@#=value$% 42.15 1422642189\n"},
		{b: "met!ric.na@me;ta#g=val$ue 42.15 1422642189\n"},

		// Test unicode characters (should fail validation)
		{b: "metric.名前 42.15 1422642189\n"},
		{b: "metric.name;tag=値 42.15 1422642189\n"},
		{b: "metric.name;标签=value 42.15 1422642189\n"},
		{b: "метрика.name 42.15 1422642189\n"},

		// Test empty tag keys/values
		{b: "metric.name;=value 42.15 1422642189\n"},
		{b: "metric.name;= 42.15 1422642189\n"},

		// Test metrics with numbers
		{"metric123 42.15 1422642189\n", "metric123", 42.15, 1422642189},
		{"123metric 42.15 1422642189\n", "123metric", 42.15, 1422642189},
		{"123 42.15 1422642189\n", "123", 42.15, 1422642189},

		// Test metrics with only valid special characters
		{"metric-_.:name 42.15 1422642189\n", "metric-_.:name", 42.15, 1422642189},
		{"metric.name;tag-_.:key=tag-_.:value 42.15 1422642189\n", "metric.name?tag-_.%3Akey=tag-_.%3Avalue", 42.15, 1422642189},

		// Additional tests for colon encoding
		{"host:port:metric 42.15 1422642189\n", "host:port:metric", 42.15, 1422642189},
		{"metric.name;service:port=web:8080 42.15 1422642189\n", "metric.name?service%3Aport=web%3A8080", 42.15, 1422642189},
		{"app:service:metric;env=prod:primary 42.15 1422642189\n", "app:service:metric?env=prod%3Aprimary", 42.15, 1422642189},
	}

	baseWithValidation := &Base{blacklistRegex: regexp.MustCompile(`[^a-zA-Z0-9.;\-_:=]{1}`)}
	for _, p := range tableWithValidation {
		name, value, timestamp, err := baseWithValidation.PlainParseLine([]byte(p.b), now, &tagBuf)
		if p.name == "" {
			// expected error
			if err == nil {
				t.Fatal("error expected")
			}
		} else {
			if string(name) != p.name {
				t.Fatalf("%#v != %#v", string(name), p.name)
			}
			if value != p.value {
				t.Fatalf("%#v != %#v", value, p.value)
			}
			if timestamp != p.timestamp {
				t.Fatalf("%d != %d", timestamp, p.timestamp)
			}
		}
	}
}

// writeBufferSink collects everything the parser hands to writeChan until the
// channel is closed, so a parser run never blocks on an undrained channel.
type writeBufferSink struct {
	wg   sync.WaitGroup
	bufs []*RowBinary.WriteBuffer
}

func newWriteBufferSink(writeChan chan *RowBinary.WriteBuffer) *writeBufferSink {
	s := &writeBufferSink{}
	s.wg.Add(1)
	go func() {
		defer s.wg.Done()
		for wb := range writeChan {
			s.bufs = append(s.bufs, wb)
		}
	}()
	return s
}

// points decodes every collected buffer, checks each point against the
// expected path, value and timestamp, releases the buffers and returns the
// number of points found across all of them. It decodes by hand instead of
// using helper/RowBinary/reader, which caps a single string at 64 KiB.
func (s *writeBufferSink) points(t *testing.T, wantPath string, wantValue float64, wantTimestamp uint32) int {
	t.Helper()
	const pointTail = 8 + 4 + 2 + 4 // value, timestamp, days, version
	total := 0
	for i, wb := range s.bufs {
		body := wb.Bytes()
		for n := 0; len(body) > 0; n++ {
			l, k := binary.Uvarint(body)
			if k <= 0 {
				t.Fatalf("buffer %d point %d: bad name length (varint %d)", i, n, k)
			}
			body = body[k:]
			if len(body) < int(l)+pointTail {
				t.Fatalf("buffer %d point %d: %d bytes left, want at least %d", i, n, len(body), int(l)+pointTail)
			}
			path := string(body[:l])
			body = body[l:]
			value := math.Float64frombits(binary.LittleEndian.Uint64(body[0:8]))
			timestamp := binary.LittleEndian.Uint32(body[8:12])
			body = body[pointTail:]

			if path != wantPath || value != wantValue || timestamp != wantTimestamp {
				t.Fatalf("buffer %d point %d: got (%s, %v, %d), want (%s, %v, %d)",
					i, n, abbreviate(path), value, timestamp, abbreviate(wantPath), wantValue, wantTimestamp)
			}
			total++
		}
		wb.Release()
	}
	return total
}

// abbreviate keeps failure output readable for the oversized names in these
// tests.
func abbreviate(s string) string {
	if len(s) <= 32 {
		return s
	}
	return fmt.Sprintf("%s...%s (%d bytes)", s[:16], s[len(s)-8:], len(s))
}

func newPlainTestBase(writeChan chan *RowBinary.WriteBuffer) *Base {
	base := &Base{}
	base.Init(zap.NewNop(), tags.DisabledTagConfig(), WriteChan(writeChan))
	return base
}

// TestPlainParseBufferSpaceDiscipline pins the fixed size of the RowBinary
// write buffer: PlainParseBuffer must flush and take a fresh buffer instead of
// writing past the end of the current one, and must drop a single point that
// cannot fit into an empty buffer at all.
func TestPlainParseBufferSpaceDiscipline(t *testing.T) {
	now := uint32(time.Now().Unix())

	// (a) and (c): many short points. "-1" means "use the buffer time", which
	// keeps the line at 7 bytes so that 30,000 lines still fit one 256 KiB
	// input buffer while needing two 512 KiB write buffers.
	t.Run("many points", func(t *testing.T) {
		const lines = 30000

		b := GetBuffer()
		b.Time = now
		for i := 0; i < lines; i++ {
			b.Write([]byte("a 1 -1\n"))
		}

		writeChan := make(chan *RowBinary.WriteBuffer, 4)
		base := newPlainTestBase(writeChan)

		sink := newWriteBufferSink(writeChan)
		var tagBuf tags.GraphiteBuf
		tagBuf.Resize(128, 4096)
		base.PlainParseBuffer(context.Background(), b, &tagBuf)
		close(writeChan)
		sink.wg.Wait()
		b.Release()

		if len(sink.bufs) < 2 {
			t.Fatalf("%d points were flushed in %d buffer(s), want more than 1", lines, len(sink.bufs))
		}
		if got := sink.points(t, "a", 1, now); got != lines {
			t.Fatalf("%d points flushed, want %d", got, lines)
		}
		if got := atomic.LoadUint64(&base.stat.metricsReceived); got != lines {
			t.Fatalf("metricsReceived = %d, want %d", got, lines)
		}
		if got := atomic.LoadUint64(&base.stat.errors); got != 0 {
			t.Fatalf("errors = %d, want 0", got)
		}
	})

	// (b): one line whose name does not fit an empty write buffer even after
	// the parser flushed it. 'a;t=' + 200,000 '%' + ' 1 -1\n' is 200,010 bytes
	// of input; every '%' is percent-escaped to '%25', so the escaped name is
	// 600,004 bytes, more than RowBinary.WriteBufferSize. Such a point must be
	// counted as an error and dropped, never written.
	t.Run("oversized escaped name", func(t *testing.T) {
		b := GetBuffer()
		b.Time = now
		b.Write([]byte("a;t=" + strings.Repeat("%", 200000) + " 1 -1\n"))

		writeChan := make(chan *RowBinary.WriteBuffer, 4)
		base := newPlainTestBase(writeChan)

		sink := newWriteBufferSink(writeChan)
		var tagBuf tags.GraphiteBuf
		tagBuf.Resize(128, 4096)
		base.PlainParseBuffer(context.Background(), b, &tagBuf)
		close(writeChan)
		sink.wg.Wait()
		b.Release()

		if got := atomic.LoadUint64(&base.stat.errors); got != 1 {
			t.Fatalf("errors = %d, want 1", got)
		}
		if got := atomic.LoadUint64(&base.stat.metricsReceived); got != 0 {
			t.Fatalf("metricsReceived = %d, want 0", got)
		}
		if len(sink.bufs) != 0 {
			t.Fatalf("%d buffer(s) flushed for a dropped point, want 0", len(sink.bufs))
		}
	})

	// The same line with 100,000 '%' escapes to a 300,004 byte name: large, but
	// still below RowBinary.WriteBufferSize-50, so it must be kept.
	t.Run("large escaped name below the limit", func(t *testing.T) {
		b := GetBuffer()
		b.Time = now
		b.Write([]byte("a;t=" + strings.Repeat("%", 100000) + " 1 -1\n"))

		writeChan := make(chan *RowBinary.WriteBuffer, 4)
		base := newPlainTestBase(writeChan)

		sink := newWriteBufferSink(writeChan)
		var tagBuf tags.GraphiteBuf
		tagBuf.Resize(128, 4096)
		base.PlainParseBuffer(context.Background(), b, &tagBuf)
		close(writeChan)
		sink.wg.Wait()
		b.Release()

		if got := atomic.LoadUint64(&base.stat.errors); got != 0 {
			t.Fatalf("errors = %d, want 0", got)
		}
		if len(sink.bufs) != 1 {
			t.Fatalf("%d buffer(s) flushed, want 1", len(sink.bufs))
		}
		if got := sink.points(t, "a?t="+strings.Repeat("%25", 100000), 1, now); got != 1 {
			t.Fatalf("%d points flushed, want 1", got)
		}
	})

	// The exact drop threshold: 'a;t=' + 174,744 '%' escapes to a 524,236
	// byte name, exactly within WriteBufferSize-50 (524,238); one more '%'
	// escapes to 524,239 bytes and must be dropped. Both boundaries are
	// pinned so the -50 slack cannot regress in either direction.
	t.Run("exact threshold boundary", func(t *testing.T) {
		for _, tc := range []struct {
			percents int
			wantKept bool
		}{
			{174744, true},  // escaped name 524,236 <= 524,238: kept
			{174745, false}, // escaped name 524,239 > 524,238: dropped
		} {
			b := GetBuffer()
			b.Time = now
			b.Write([]byte("a;t=" + strings.Repeat("%", tc.percents) + " 1 -1\n"))

			writeChan := make(chan *RowBinary.WriteBuffer, 4)
			base := newPlainTestBase(writeChan)

			sink := newWriteBufferSink(writeChan)
			var tagBuf tags.GraphiteBuf
			tagBuf.Resize(128, 4096)
			base.PlainParseBuffer(context.Background(), b, &tagBuf)
			close(writeChan)
			sink.wg.Wait()
			b.Release()

			if tc.wantKept {
				if got := atomic.LoadUint64(&base.stat.errors); got != 0 {
					t.Fatalf("%d percents: errors = %d, want 0", tc.percents, got)
				}
				if got := sink.points(t, "a?t="+strings.Repeat("%25", tc.percents), 1, now); got != 1 {
					t.Fatalf("%d percents: %d points flushed, want 1", tc.percents, got)
				}
			} else {
				if got := atomic.LoadUint64(&base.stat.errors); got != 1 {
					t.Fatalf("%d percents: errors = %d, want 1", tc.percents, got)
				}
				if len(sink.bufs) != 0 {
					t.Fatalf("%d percents: %d buffer(s) flushed for a dropped point, want 0", tc.percents, len(sink.bufs))
				}
			}
		}
	})

	// A cancelled context must unblock the mid-buffer handoff: with an
	// unbuffered writeChan nobody reads, the second large point cannot fit
	// the current buffer, and the parser must take the ctx.Done() branch,
	// release the buffer and return instead of blocking forever. It returns
	// before the stat accounting, so nothing may be counted.
	t.Run("cancelled context unblocks handoff", func(t *testing.T) {
		b := GetBuffer()
		b.Time = now
		b.Write([]byte("a;t=" + strings.Repeat("%", 100000) + " 1 -1\n"))
		b.Write([]byte("b;t=" + strings.Repeat("%", 100000) + " 1 -1\n"))

		// unbuffered, no consumer: the send blocks and only ctx.Done() is ready
		writeChan := make(chan *RowBinary.WriteBuffer)
		base := newPlainTestBase(writeChan)

		var tagBuf tags.GraphiteBuf
		tagBuf.Resize(128, 4096)

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		done := make(chan struct{})
		go func() {
			base.PlainParseBuffer(ctx, b, &tagBuf)
			close(done)
		}()

		select {
		case <-done:
			// returned instead of blocking on the send: the property holds
		case <-time.After(5 * time.Second):
			t.Fatal("PlainParseBuffer did not return on a cancelled context (blocked on writeChan send)")
		}
		b.Release()

		if got := atomic.LoadUint64(&base.stat.metricsReceived); got != 0 {
			t.Fatalf("metricsReceived = %d, want 0 (cancelled return skips accounting)", got)
		}
		if got := atomic.LoadUint64(&base.stat.errors); got != 0 {
			t.Fatalf("errors = %d, want 0", got)
		}
	})
}
