package carbon

import (
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/receiver"
	"github.com/lomik/zapwriter"
)

// TestAppPausesAndRecovers is an end-to-end test of spool backpressure:
// while ClickHouse is down, ingestion is accepted until the spool reaches
// data.max-size, then the TCP listener stops accepting connections (dials
// are refused) and INSERT attempts die down. When ClickHouse comes back,
// ingestion resumes and the spool drains: no default.* chunk file is left
// behind except the writer's current in-progress chunk.
func TestAppPausesAndRecovers(t *testing.T) {
	var up atomic.Bool
	var inserts int64

	ch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if strings.Contains(r.URL.RawQuery, "INSERT") {
			atomic.AddInt64(&inserts, 1)
		}
		// like a real ClickHouse, consume the whole body before answering
		_, _ = io.Copy(io.Discard, r.Body)
		if up.Load() {
			w.WriteHeader(http.StatusOK)
			return
		}
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer ch.Close()

	dir := t.TempDir()
	dataDir := filepath.Join(dir, "data")
	configPath := filepath.Join(dir, "carbon-clickhouse.conf")

	configBody := fmt.Sprintf(`
[common]
max-cpu = 4
enabled = false

[data]
path = %q
chunk-interval = "100ms"
max-size = "256k"
min-free = "0"

[upload.points]
type = "points"
table = "points"
threads = 1
url = %q
timeout = "10s"

[tcp]
enabled = true
listen = "127.0.0.1:0"

[udp]
enabled = false

[pickle]
enabled = false

[grpc]
enabled = false

[prometheus]
enabled = false

[telegraf_http_json]
enabled = false

[pprof]
enabled = false

[[logging]]
file = "stderr"
level = "warn"
`, dataDir, ch.URL+"/")

	if err := os.WriteFile(configPath, []byte(configBody), 0644); err != nil {
		t.Fatal(err)
	}

	app := New(configPath)
	if err := app.ParseConfig(true); err != nil {
		t.Fatal(err)
	}
	if err := zapwriter.ApplyConfig(app.Config.Logging); err != nil {
		t.Fatal(err)
	}
	if err := app.Start(); err != nil {
		t.Fatal(err)
	}
	defer app.Stop()

	tcp, ok := app.TCP.(*receiver.TCP)
	if !ok {
		t.Fatalf("TCP receiver is %T, want *receiver.TCP", app.TCP)
	}
	addr := tcp.Addr().(*net.TCPAddr).String()

	// Fill the spool with unique metrics at a steady brisk rate (~400 KB/s,
	// paced by the 25 ms ticker so the extra data that piles up while the
	// budget comes to its conclusion stays bounded). Stop as soon as a dial
	// is refused, which happens once the spool paused ingestion.
	const (
		maxSize      = 256 * 1024
		linesPerTick = 400
	)

	feed := time.NewTicker(25 * time.Millisecond)
	defer feed.Stop()

	deadline := time.Now().Add(20 * time.Second)
	buf := make([]byte, 0, 16*1024)
	var seq int64
	paused := false

	for time.Now().Before(deadline) {
		<-feed.C

		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err != nil {
			// the listener refuses connections: ingestion is paused
			paused = true
			break
		}

		now := time.Now().Unix()
		for i := 0; i < linesPerTick; i++ {
			seq++
			buf = append(buf, "spool.test."...)
			buf = strconv.AppendInt(buf, seq, 10)
			buf = append(buf, " 1 "...)
			buf = strconv.AppendInt(buf, now, 10)
			buf = append(buf, '\n')
		}
		// the listener may close under us while pausing; either way the
		// bytes were offered
		conn.Write(buf)
		conn.Close()
		buf = buf[:0]
	}

	if !paused {
		t.Fatalf("spool did not reach max-size within 20s (%d points sent)", seq)
	}

	// The spool must have stopped near max-size. The overshoot above
	// max-size is bounded by the budget check interval (1 s of ingestion)
	// plus the chunk being written and in-flight data.
	entries, err := os.ReadDir(dataDir)
	if err != nil {
		t.Fatal(err)
	}

	var onDisk int64
	for _, e := range entries {
		if e.IsDir() || !strings.HasPrefix(e.Name(), "default.") {
			continue
		}
		fi, err := e.Info()
		if err != nil {
			t.Fatal(err)
		}
		onDisk += fi.Size()
	}

	const margin = 640 * 1024
	if onDisk > int64(maxSize)+margin {
		t.Fatalf("spool grew to %d bytes, want <= %d (max-size %d + margin %d)", onDisk, int64(maxSize)+margin, maxSize, margin)
	}

	// While paused (ClickHouse still down), INSERT attempts must die down:
	// the uploader's shared backoff engages and it probes /ping instead of
	// re-parsing files.
	before := atomic.LoadInt64(&inserts)
	time.Sleep(3 * time.Second)
	if delta := atomic.LoadInt64(&inserts) - before; delta > 3 {
		t.Fatalf("%d INSERT requests in 3 s while paused, want <= 3", delta)
	}

	// Bring ClickHouse back: a dial must succeed again on the same address
	// within 15 s.
	up.Store(true)

	resumeDeadline := time.Now().Add(15 * time.Second)
	resumed := false
	for time.Now().Before(resumeDeadline) {
		conn, err := net.DialTimeout("tcp", addr, time.Second)
		if err == nil {
			conn.Close()
			resumed = true
			break
		}
		time.Sleep(100 * time.Millisecond)
	}
	if !resumed {
		t.Fatal("ingestion did not resume within 15 s after ClickHouse came back")
	}

	// The spool must drain completely: the only default.* file that may
	// remain is the writer's current in-progress chunk (which is recycled
	// every chunk interval).
	drainDeadline := time.Now().Add(15 * time.Second)
	for {
		entries, err := os.ReadDir(dataDir)
		if err != nil {
			t.Fatal(err)
		}

		leftover := 0
		for _, e := range entries {
			if e.IsDir() || !strings.HasPrefix(e.Name(), "default.") {
				continue
			}
			if app.Writer.IsInProgress(filepath.Join(dataDir, e.Name())) {
				continue // the chunk currently being written
			}
			leftover++
		}
		if leftover == 0 {
			break
		}
		if time.Now().After(drainDeadline) {
			t.Fatalf("%d spool chunks still on disk 15 s after recovery", leftover)
		}
		time.Sleep(100 * time.Millisecond)
	}
}
