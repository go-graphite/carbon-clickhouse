package receiver

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/RowBinary/reader"
	"github.com/lomik/carbon-clickhouse/helper/tags"
	"github.com/lomik/carbon-clickhouse/helper/tests"
	"github.com/lomik/zapwriter"
	"github.com/stretchr/testify/assert"
	"go.uber.org/zap"
)

func TestTelegrafEncodeTags(t *testing.T) {
	tests := []struct {
		name string
		tags map[string]string
		want string
	}{
		{
			name: "tags with spaces",
			tags: map[string]string{
				"name": "name with space",
				"tag":  "value with space",
			},
			want: "_name=name+with+space&tag=value+with+space",
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			assert.Equal(t, tt.want, TelegrafEncodeTags(tt.tags))
		})
	}
}

func TestTelegrafHttpJson(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer)
	address, err := tests.GetFreeTCPPort("")
	if err != nil {
		t.Fatal("get free port", err)
	}

	payload := TelegrafHttpPayload{
		Metrics: []TelegrafHttpMetric{
			{
				Name:      "name with space.",
				Fields:    map[string]interface{}{"counter": 3538944},
				Tags:      map[string]string{"key with space": "value with space", "name": "name_value"},
				Timestamp: 1670348700,
			},
			{
				Name:      "name with space.",
				Fields:    map[string]interface{}{"gauge": 3538945},
				Tags:      map[string]string{"key2": "value2", "key1": "value2"},
				Timestamp: 1670348702,
			},
		},
	}

	// paths are encoded
	wantPoints := []reader.Point{
		{
			Path:      "name%20with%20space.counter?key+with+space=value+with+space&_name=name_value",
			Value:     3538944,
			Timestamp: 1670348700,
			Days:      19332,
		},
		{
			Path:      "name%20with%20space.gauge?key1=value2&key2=value2",
			Value:     3538945,
			Timestamp: 1670348702,
			Days:      19332,
		},
	}

	out, err := json.Marshal(&payload)
	if err != nil {
		t.Fatal("payload marshal", err)
	}

	// simulate writer
	var rawBuf bytes.Buffer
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

	r, err := New(
		"telegraf+http+json://"+address,
		tags.DisabledTagConfig(),
		ParseThreads(runtime.GOMAXPROCS(-1)*2),
		WriteChan(writeChan),
		DropFuture(uint32(0)),
		DropPast(uint32(0)),
		DropLongerThan(0),
		ReadTimeout(uint32(120)),
	)
	if err != nil {
		t.Fatal("receiver New()", err)
	}

	start := uint32(time.Now().Unix())

	req, err := http.NewRequest("POST", "http://"+address, bytes.NewReader(out))
	if err != nil {
		t.Fatal("http.NewRequest()", err)
	}
	req.Header.Set("Content-Type", "application/json")

	client := &http.Client{}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal("POST", err)
	}
	resp.Body.Close()

	time.Sleep(100 * time.Millisecond)
	cancel()
	wg.Wait()
	_ = r

	verifyIndexUploaded(t, &rawBuf, wantPoints, start, uint32(time.Now().Unix()))
}

// telegrafTestBody builds a request body with a single metric: name, one tag
// value, and fieldCount float fields named f0..fN.
func telegrafTestBody(t *testing.T, name string, tagValue string, fieldCount int) []byte {
	t.Helper()
	fields := make(map[string]interface{}, fieldCount)
	for i := 0; i < fieldCount; i++ {
		fields["f"+strconv.Itoa(i)] = float64(i)
	}
	payload := TelegrafHttpPayload{
		Metrics: []TelegrafHttpMetric{
			{
				Name:      name,
				Timestamp: 1670348700,
				Fields:    fields,
				Tags:      map[string]string{"key": tagValue},
			},
		},
	}
	body, err := json.Marshal(&payload)
	if err != nil {
		t.Fatalf("payload marshal: %v", err)
	}
	return body
}

// telegrafTestReceiver builds a telegraf HTTP JSON receiver that hands the
// assembled write buffers to writeChan. It is constructed in-package instead of
// through New(): the receiver's Listen goroutine calls logger.Fatal when Serve
// returns, so a listening receiver cannot be stopped inside a test.
func telegrafTestReceiver(t *testing.T, writeChan chan *RowBinary.WriteBuffer) *TelegrafHttpJson {
	t.Helper()
	rcv := &TelegrafHttpJson{}
	rcv.Init(
		zap.NewNop(),
		tags.DisabledTagConfig(),
		WriteChan(writeChan),
		ConcatChar("_"),
		DropFuture(uint32(0)),
		DropPast(uint32(0)),
		DropLongerThan(0),
		ReadTimeout(uint32(120)),
	)
	return rcv
}

// TestTelegrafPerFieldCostBounded pins the per-request cost of process to the
// size of the request body plus a fixed assembly budget. Before the fix the
// metric name was re-escaped and the escaped tag string re-copied for every
// field, so cost was ~fields x escaped tags: unmodified upstream allocates
// 1287 MiB in 192 ms for the 533 KiB body used here (measured on 4cedaf4).
func TestTelegrafPerFieldCostBounded(t *testing.T) {
	const (
		maxAlloc   = 64 << 20
		maxElapsed = 100 * time.Millisecond
		// assemblyBudget mirrors maxTelegrafSerializedBytes, the per-request
		// limit on assembled name bytes.
		assemblyBudget = 64 << 20 // pinned to the literal 64 MiB, not maxTelegrafSerializedBytes
	)

	writeChan := make(chan *RowBinary.WriteBuffer, 8)
	stopDrain := make(chan struct{})
	var drainWG sync.WaitGroup
	drainWG.Add(1)
	go func() {
		defer drainWG.Done()
		for {
			select {
			case wb := <-writeChan:
				wb.Release()
			case <-stopDrain:
				return
			}
		}
	}()
	t.Cleanup(func() {
		close(stopDrain)
		drainWG.Wait()
	})

	rcv := telegrafTestReceiver(t, writeChan)

	// 512 KiB of '!' tag bytes escape to ~1.5 MiB and used to be copied once
	// per field, 800 times; the short name keeps the structural name cap out
	// of the measurement. The first assembled point already exceeds the
	// writer's per-point bound, so the request is rejected after one field.
	hostile := telegrafTestBody(t, "m", strings.Repeat("!", 512<<10), 800)

	runtime.GC()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	start := time.Now()
	err := rcv.process(context.Background(), hostile)
	elapsed := time.Since(start)
	runtime.ReadMemStats(&m1)
	alloc := m1.TotalAlloc - m0.TotalAlloc

	t.Logf("hostile body %d bytes: %v, TotalAlloc %d MiB", len(hostile), elapsed, alloc>>20)

	if alloc > maxAlloc {
		t.Errorf("TotalAlloc %d MiB for a %d-byte body, want < %d MiB",
			alloc>>20, len(hostile), maxAlloc>>20)
	}
	if elapsed > maxElapsed {
		t.Errorf("process took %v for a %d-byte body, want < %v",
			elapsed, len(hostile), maxElapsed)
	}
	if !errors.Is(err, errTelegrafPayloadTooLarge) {
		t.Errorf("process error = %v, want %v", err, errTelegrafPayloadTooLarge)
	}
	if dropped := atomic.LoadUint64(&rcv.stat.tooLongDropped); dropped == 0 {
		t.Error("tooLongDropped was not incremented for the rejected request")
	}

	srv := httptest.NewServer(rcv)
	t.Cleanup(srv.Close)

	post := func(t *testing.T, body []byte) int {
		t.Helper()
		req, err := http.NewRequest("POST", srv.URL, bytes.NewReader(body))
		if err != nil {
			t.Fatalf("http.NewRequest(): %v", err)
		}
		req.Header.Set("Content-Type", "application/json")
		resp, err := (&http.Client{}).Do(req)
		if err != nil {
			t.Fatalf("POST: %v", err)
		}
		resp.Body.Close()
		return resp.StatusCode
	}

	t.Run("structural violations answer 400", func(t *testing.T) {
		// a body whose single violation is structural (the name cap) is not
		// "too large": it answers 400 with the structural message
		structural := telegrafTestBody(t, strings.Repeat("x", 512<<10), "value", 2)
		if status := post(t, structural); status != http.StatusBadRequest {
			t.Fatalf("status = %d, want %d", status, http.StatusBadRequest)
		}
	})

	t.Run("structural caps are pinned", func(t *testing.T) {
		t.Run("name cap", func(t *testing.T) {
			if err := rcv.process(context.Background(), telegrafTestBody(t, strings.Repeat("x", maxTelegrafName+1), "value", 1)); !errors.Is(err, errTelegrafMalformed) {
				t.Fatalf("process error = %v, want %v", err, errTelegrafMalformed)
			}
		})
		t.Run("tag cap", func(t *testing.T) {
			tags := make(map[string]string, maxTelegrafTags+1)
			for i := 0; i <= maxTelegrafTags; i++ {
				tags[fmt.Sprintf("k%d", i)] = "v"
			}
			payload := &TelegrafHttpPayload{Metrics: []TelegrafHttpMetric{{
				Name: "tagcapped", Timestamp: 1670348700,
				Tags:   tags,
				Fields: map[string]interface{}{"value": 1.0},
			}}}
			body, err := json.Marshal(payload)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			if err := rcv.process(context.Background(), body); !errors.Is(err, errTelegrafMalformed) {
				t.Fatalf("process error = %v, want %v", err, errTelegrafMalformed)
			}
		})
		t.Run("field cap", func(t *testing.T) {
			fields := make(map[string]interface{}, maxTelegrafFields+1)
			for i := 0; i <= maxTelegrafFields; i++ {
				fields[fmt.Sprintf("f%d", i)] = float64(i)
			}
			payload := &TelegrafHttpPayload{Metrics: []TelegrafHttpMetric{{
				Name: "fieldcapped", Timestamp: 1670348700, Fields: fields,
			}}}
			body, err := json.Marshal(payload)
			if err != nil {
				t.Fatalf("marshal: %v", err)
			}
			if err := rcv.process(context.Background(), body); !errors.Is(err, errTelegrafMalformed) {
				t.Fatalf("process error = %v, want %v", err, errTelegrafMalformed)
			}
		})
		t.Run("per-point bound", func(t *testing.T) {
			// a per-point assembled length above the writer's own drop
			// threshold is rejected by the per-point disjunct, not the
			// request budget: short body, no structural violation
			if err := rcv.process(context.Background(), telegrafTestBody(t, "pp", strings.Repeat("!", 200000), 1)); !errors.Is(err, errTelegrafPayloadTooLarge) {
				t.Fatalf("process error = %v, want %v", err, errTelegrafPayloadTooLarge)
			}
		})
	})

	t.Run("in-budget payload is written", func(t *testing.T) {
		body := telegrafTestBody(t, "inbudget", "value", 2000)
		before := atomic.LoadUint64(&rcv.stat.samplesReceived)
		if err := rcv.process(context.Background(), body); err != nil {
			t.Fatalf("process: %v", err)
		}
		if got := atomic.LoadUint64(&rcv.stat.samplesReceived) - before; got != 2000 {
			t.Fatalf("samplesReceived delta = %d, want 2000", got)
		}
	})

	t.Run("assembly budget rejects the request", func(t *testing.T) {
		// ~30 KiB assembled per field against the 64 MiB budget: the request
		// is rejected mid-metric instead of assembling all 3000 fields, and
		// the points assembled BEFORE the rejection are still written —
		// the rejection must not silently discard them.
		body := telegrafTestBody(t, "budget", strings.Repeat("!", 10000), 3000)
		before := atomic.LoadUint64(&rcv.stat.samplesReceived)
		if err := rcv.process(context.Background(), body); !errors.Is(err, errTelegrafPayloadTooLarge) {
			t.Fatalf("process error = %v, want %v", err, errTelegrafPayloadTooLarge)
		}
		written := atomic.LoadUint64(&rcv.stat.samplesReceived) - before
		if written == 0 {
			t.Fatal("expected partial success before the rejection")
		}
		if written >= 3000 {
			t.Fatalf("samplesReceived delta = %d, want fewer than 3000 (budget rejected the rest)", written)
		}
		costPerPoint := uint64(len("budget") + 1 + len("f2999") + 1 + len("key="+strings.Repeat("%21", 10000)))
		if assembled := written * costPerPoint; assembled > assemblyBudget+2*costPerPoint {
			t.Fatalf("assembled %d bytes for a %d-byte budget", assembled, assemblyBudget)
		}
	})

	t.Run("metric cap rejects the request", func(t *testing.T) {
		metrics := make([]TelegrafHttpMetric, maxTelegrafMetrics+1)
		for i := range metrics {
			metrics[i] = TelegrafHttpMetric{
				Name:      "capped",
				Timestamp: 1670348700,
				Fields:    map[string]interface{}{"value": float64(i)},
			}
		}
		body, err := json.Marshal(&TelegrafHttpPayload{Metrics: metrics})
		if err != nil {
			t.Fatalf("payload marshal: %v", err)
		}
		before := atomic.LoadUint64(&rcv.stat.samplesReceived)
		if err := rcv.process(context.Background(), body); !errors.Is(err, errTelegrafMalformed) {
			t.Fatalf("process error = %v, want %v", err, errTelegrafMalformed)
		}
		if got := atomic.LoadUint64(&rcv.stat.samplesReceived) - before; got != 0 {
			t.Fatalf("samplesReceived delta = %d, want 0", got)
		}
	})

	t.Run("over-budget request answers 413", func(t *testing.T) {
		budgetBody := telegrafTestBody(t, "budget", strings.Repeat("!", 10000), 3000)
		if status := post(t, budgetBody); status != http.StatusRequestEntityTooLarge {
			t.Fatalf("status = %d, want %d", status, http.StatusRequestEntityTooLarge)
		}
	})

	t.Run("pre-cancelled context keeps the loop behavior", func(t *testing.T) {
		// process does not consult ctx inside the walk: a pre-cancelled context
		// still assembles the whole in-budget payload and returns nil. Only the
		// writer's Flush observes ctx.
		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		body := telegrafTestBody(t, "cancelled", "value", 16)
		start := time.Now()
		if err := rcv.process(ctx, body); err != nil {
			t.Fatalf("process with a cancelled context = %v, want nil", err)
		}
		if elapsed := time.Since(start); elapsed > time.Second {
			t.Fatalf("process with a cancelled context took %v", elapsed)
		}
	})
}

// countTelegrafPoints decodes the graphite points of one delivered write
// buffer: uvarint name length, name, then value(8) timestamp(4) days(2)
// version(4).
func countTelegrafPoints(t *testing.T, b []byte) int {
	t.Helper()
	n := 0
	for len(b) > 0 {
		l, k := binary.Uvarint(b)
		if k <= 0 || uint64(len(b)-k) < l+18 {
			t.Fatalf("malformed write buffer at point %d", n)
		}
		b = b[k+int(l)+18:]
		n++
	}
	return n
}

// TestTelegrafDeliversAllAssembledPoints pins the partial-flush invariant on
// what actually reaches writeChan: the points of a rejected request, including
// the final partially filled buffer, are delivered and match samplesReceived.
func TestTelegrafDeliversAllAssembledPoints(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 4096)
	rcv := telegrafTestReceiver(t, writeChan)

	// ~30 KiB per assembled point: ~17 points per 512 KiB buffer, rejected by
	// the request budget part-way through the 3000 fields.
	body := telegrafTestBody(t, "budget", strings.Repeat("!", 10000), 3000)
	before := atomic.LoadUint64(&rcv.stat.samplesReceived)
	if err := rcv.process(context.Background(), body); !errors.Is(err, errTelegrafPayloadTooLarge) {
		t.Fatalf("process error = %v, want %v", err, errTelegrafPayloadTooLarge)
	}
	counted := atomic.LoadUint64(&rcv.stat.samplesReceived) - before

	close(writeChan)
	var delivered, buffers, lastPoints int
	for wb := range writeChan {
		lastPoints = countTelegrafPoints(t, wb.Bytes())
		delivered += lastPoints
		buffers++
		wb.Release()
	}
	if counted == 0 || buffers < 2 {
		t.Fatalf("counted %d points in %d buffers, want a multi-buffer partial success", counted, buffers)
	}
	if uint64(delivered) != counted {
		t.Fatalf("delivered %d points to writeChan, samplesReceived delta = %d (final buffer held %d points)", delivered, counted, lastPoints)
	}
}

// TestTelegrafOversizedFieldKeyRejectedBeforeEscape: a numeric field whose raw
// key already exceeds the writer's per-point bound must not be escaped (up to
// 3x its size) or copied before it is rejected.
func TestTelegrafOversizedFieldKeyRejectedBeforeEscape(t *testing.T) {
	writeChan := make(chan *RowBinary.WriteBuffer, 8)
	rcv := telegrafTestReceiver(t, writeChan)

	const keyLen = 4 << 20
	body := []byte(`{"metrics":[{"name":"m","timestamp":1670348700,"fields":{"` +
		strings.Repeat("!", keyLen) + `":1}}]}`)

	runtime.GC()
	var m0, m1 runtime.MemStats
	runtime.ReadMemStats(&m0)
	err := rcv.process(context.Background(), body)
	runtime.ReadMemStats(&m1)
	alloc := m1.TotalAlloc - m0.TotalAlloc

	if !errors.Is(err, errTelegrafPayloadTooLarge) {
		t.Fatalf("process error = %v, want %v", err, errTelegrafPayloadTooLarge)
	}
	// decoding the body costs about keyLen; escaping would add 3x keyLen
	// plus builder growth on top
	t.Logf("TotalAlloc %d MiB for a %d MiB key", alloc>>20, keyLen>>20)
	if alloc > 2*keyLen {
		t.Errorf("TotalAlloc %d MiB for a %d MiB key: the key was escaped before the size check", alloc>>20, keyLen>>20)
	}
	if atomic.LoadUint64(&rcv.stat.tooLongDropped) == 0 {
		t.Error("tooLongDropped was not incremented")
	}
}

// TestTelegrafBodyCap: ServeHTTP must not read more than maxTelegrafBodyBytes.
func TestTelegrafBodyCap(t *testing.T) {
	rcv := telegrafTestReceiver(t, make(chan *RowBinary.WriteBuffer, 1))
	body := append([]byte(`{"metrics":[]}`), bytes.Repeat([]byte(" "), maxTelegrafBodyBytes)...)
	rec := httptest.NewRecorder()
	rcv.ServeHTTP(rec, httptest.NewRequest("POST", "/", bytes.NewReader(body)))
	if rec.Code != http.StatusRequestEntityTooLarge {
		t.Fatalf("status = %d, want %d", rec.Code, http.StatusRequestEntityTooLarge)
	}
	rec = httptest.NewRecorder()
	rcv.ServeHTTP(rec, httptest.NewRequest("POST", "/", bytes.NewReader(body[:maxTelegrafBodyBytes])))
	if rec.Code != http.StatusOK {
		t.Fatalf("status at the cap = %d, want %d", rec.Code, http.StatusOK)
	}
}

func BenchmarkTelegrafHttpJson5(b *testing.B) {
	writeChan := make(chan *RowBinary.WriteBuffer)
	// simulate writer
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		for {
			select {
			case b := <-writeChan:
				b.Release()
			case <-ctx.Done():
				return
			}
		}
	}()
	r := &TelegrafHttpJson{}
	r.Init(zapwriter.Logger("telegraf"), tags.DisabledTagConfig())

	r.Base.writeChan = writeChan

	payload := TelegrafHttpPayload{
		Metrics: []TelegrafHttpMetric{
			{
				Name:      "name with space1.",
				Fields:    map[string]interface{}{"counter": 3538944},
				Tags:      map[string]string{"key with space": "value with space", "name": "name_value"},
				Timestamp: 1670348700,
			},
			{
				Name:      "name with space2.",
				Fields:    map[string]interface{}{"gauge": 3538945},
				Tags:      map[string]string{"key2": "value2", "key1": "value2"},
				Timestamp: 1670348702,
			},
			{
				Name:      "name with space3.",
				Fields:    map[string]interface{}{"gauge": 3538945},
				Tags:      map[string]string{"key2": "value2", "key1": "value2"},
				Timestamp: 1670348702,
			},
			{
				Name:      "name with space4.",
				Fields:    map[string]interface{}{"gauge": 3538945},
				Tags:      map[string]string{"key2": "value2", "key1": "value2"},
				Timestamp: 1670348702,
			},
			{
				Name:      "name with space5.",
				Fields:    map[string]interface{}{"gauge": 3538945},
				Tags:      map[string]string{"key2": "value2", "key1": "value2"},
				Timestamp: 1670348702,
			},
		},
	}
	out, err := json.Marshal(&payload)
	if err != nil {
		b.Fatal("payload marshal", err)
	}

	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if err := r.process(context.Background(), out); err != nil {
			b.Fatal("process", err)
		}
	}
	b.StopTimer()

	cancel()
	wg.Wait()
}
