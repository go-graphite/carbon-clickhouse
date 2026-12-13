package main

import (
	"bytes"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// buildBinary compiles the daemon into dir. The point of these tests is the
// wiring in main itself, so they must run the real binary, not the helpers.
func buildBinary(t *testing.T, dir string) string {
	t.Helper()
	bin := filepath.Join(dir, "carbon-clickhouse")
	cmd := exec.Command("go", "build", "-o", bin, ".")
	out, err := cmd.CombinedOutput()
	require.NoError(t, err, "go build: %s", out)
	return bin
}

// writeCerts creates a small self-signed CA and client certificate, the shape
// ParseClientTLSConfig accepts for an [upload.<name>.tls] section.
func writeCerts(t *testing.T, dir string) (caPath, keyPath, certPath string) {
	t.Helper()

	newKey := func() *ecdsa.PrivateKey {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		return key
	}
	encodeKey := func(name string, key *ecdsa.PrivateKey) string {
		der, err := x509.MarshalECPrivateKey(key)
		require.NoError(t, err)
		path := filepath.Join(dir, name)
		require.NoError(t, os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: der}), 0o600))
		return path
	}

	caKey := newKey()
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(24 * time.Hour),
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	require.NoError(t, err)
	caPath = filepath.Join(dir, "ca.crt")
	require.NoError(t, os.WriteFile(caPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: caDER}), 0o644))

	clientKey := newKey()
	clientTmpl := &x509.Certificate{
		SerialNumber: big.NewInt(2),
		Subject:      pkix.Name{CommonName: "test-client"},
		NotBefore:    time.Now().Add(-time.Hour),
		NotAfter:     time.Now().Add(24 * time.Hour),
		DNSNames:     []string{"localhost"},
	}
	clientDER, err := x509.CreateCertificate(rand.Reader, clientTmpl, caTmpl, &clientKey.PublicKey, caKey)
	require.NoError(t, err)
	certPath = filepath.Join(dir, "client.crt")
	require.NoError(t, os.WriteFile(certPath, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: clientDER}), 0o644))

	return caPath, encodeKey("client.key", clientKey), certPath
}

// insecureConfig writes a config with two https uploaders whose [tls] sections
// set insecure-skip-verify = true, everything else inert (no receivers bound,
// data and logs in tmp).
func insecureConfig(t *testing.T, dir string, caPath, keyPath, certPath string) string {
	t.Helper()
	path := filepath.Join(dir, "carbon-clickhouse.conf")
	content := fmt.Sprintf(`
[common]
metric-endpoint = ""

[data]
path = %q

[logging]
file = %q

[upload.graphite]
type = "points"
table = "graphite"
url = "https://127.0.0.1:8443/"

[upload.graphite.tls]
ca-cert = [ %q ]
server-name = "localhost"
insecure-skip-verify = true

[[upload.graphite.tls.certificates]]
key = %q
cert = %q

[upload.graphite_tree]
type = "tree"
table = "graphite_tree"
url = "https://127.0.0.1:8443/"

[upload.graphite_tree.tls]
ca-cert = [ %q ]
server-name = "localhost"
insecure-skip-verify = true

[[upload.graphite_tree.tls.certificates]]
key = %q
cert = %q

[tcp]
enabled = false

[udp]
enabled = false

[pickle]
enabled = false
`, filepath.Join(dir, "data"), filepath.Join(dir, "daemon.log"), caPath, keyPath, certPath, caPath, keyPath, certPath)
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	return path
}

// TestCheckConfigSurfacesTLSWarnings pins main's -check-config call site
// (carbon-clickhouse.go: checkConfigReport(os.Stdout, app.Config.TLSWarnings)):
// the binary itself, run on a config with two insecure uploaders, must print
// one sorted warning line per uploader plus the summary count and exit 0.
// Deleting the call in main must fail this test - the whole point of the task
// is that a dead warning channel needs a witness.
func TestCheckConfigSurfacesTLSWarnings(t *testing.T) {
	dir := t.TempDir()
	bin := buildBinary(t, dir)
	caPath, keyPath, certPath := writeCerts(t, dir)
	cfg := insecureConfig(t, dir, caPath, keyPath, certPath)

	cmd := exec.Command(bin, "-check-config", "-config", cfg)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	out, err := cmd.Output()
	require.NoError(t, err, "-check-config must exit 0: stdout=%q stderr=%q", out, stderr.String())

	assert.Empty(t, stderr.String(), "-check-config writes its report to stdout; no logger exists in this mode")
	text := string(out)
	assert.Contains(t, text, `warning: upload "graphite":`)
	assert.Contains(t, text, "InsecureSkipVerify is set to true")
	assert.Contains(t, text, `warning: upload "graphite_tree":`)
	assert.Contains(t, text, "config OK, 2 warning(s)")
}

// TestDaemonEmitsTLSWarningsAfterApplyConfig pins main's daemon call site
// (carbon-clickhouse.go: logConfigWarnings(zapwriter.Logger("config"), ...)):
// the daemon, started on the same insecure config, writes exactly one warn
// entry to its log - after zapwriter.ApplyConfig, which is the only moment
// the logger exists. Deleting the call in main must fail this test.
func TestDaemonEmitsTLSWarningsAfterApplyConfig(t *testing.T) {
	dir := t.TempDir()
	bin := buildBinary(t, dir)
	caPath, keyPath, certPath := writeCerts(t, dir)
	cfg := insecureConfig(t, dir, caPath, keyPath, certPath)
	logPath := filepath.Join(dir, "daemon.log")

	// stdio is captured so a startup fatal names its cause instead of
	// surfacing as a SIGTERM-timeout failure
	var stdout, stderr bytes.Buffer
	cmd := exec.Command(bin, "-config", cfg)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	require.NoError(t, cmd.Start())
	defer func() {
		// only a kill: the single Wait lives in the goroutine below
		_ = cmd.Process.Kill()
	}()

	// the warn line appears once the daemon is up; the uploader failing to
	// reach 127.0.0.1:8443 only adds noise after it
	require.Eventually(t, func() bool {
		b, err := os.ReadFile(logPath)
		if err != nil {
			return false
		}
		return strings.Contains(string(b), "insecure options detected in config") &&
			strings.Contains(string(b), "InsecureSkipVerify")
	}, 10*time.Second, 50*time.Millisecond, "the daemon must emit the TLS warnings into its log")

	require.NoError(t, cmd.Process.Signal(syscall.SIGTERM))
	done := make(chan error, 1)
	go func() { done <- cmd.Wait() }()
	select {
	case err := <-done:
		require.NoError(t, err, "the daemon must exit cleanly on SIGTERM (stdout=%q stderr=%q)",
			stdout.String(), stderr.String())
	case <-time.After(10 * time.Second):
		t.Fatalf("the daemon did not exit on SIGTERM (stdout=%q stderr=%q)",
			stdout.String(), stderr.String())
	}

	// re-read AFTER the exit, so a regression that emitted a second warning
	// during shutdown is caught too
	final, err := os.ReadFile(logPath)
	require.NoError(t, err)
	assert.Equal(t, 1, strings.Count(string(final), "insecure options detected in config"),
		"the warning must be emitted exactly once, over the daemon's whole lifetime")
}
