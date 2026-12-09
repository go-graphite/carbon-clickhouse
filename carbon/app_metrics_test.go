package carbon

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"testing"

	"github.com/lomik/zapwriter"
)

// TestAppMetricEndpointNone covers metric-endpoint = "none" (upstream #57):
// the app parses and starts with internal metrics turned off (app.Collector
// stays nil), while metric-endpoint = "local" still creates the collector.
func TestAppMetricEndpointNone(t *testing.T) {
	ch := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
	}))
	defer ch.Close()

	for _, tc := range []struct {
		name     string
		endpoint string
		wantNil  bool
	}{
		{"none", "none", true},
		{"local", "local", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			dataDir := filepath.Join(dir, "data")
			configPath := filepath.Join(dir, "carbon-clickhouse.conf")

			configBody := fmt.Sprintf(`
[common]
max-cpu = 4
enabled = true
metric-endpoint = %q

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
`, tc.endpoint, dataDir, ch.URL+"/")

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

			if tc.wantNil && app.Collector != nil {
				t.Fatalf("app.Collector = %v, want nil for metric-endpoint %q", app.Collector, tc.endpoint)
			}
			if !tc.wantNil && app.Collector == nil {
				t.Fatalf("app.Collector is nil, want a collector for metric-endpoint %q", tc.endpoint)
			}
		})
	}
}
