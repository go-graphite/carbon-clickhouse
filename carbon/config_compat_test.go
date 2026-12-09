package carbon

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"fmt"
	"math/big"
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeConfig puts content into a config file inside t.TempDir and returns
// its path.
func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "carbon-clickhouse.conf")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	return path
}

// TestConfigCompat pins the config file decoding behaviour (default
// -config-print-default output, scalar shorthands accepted by existing user
// configs and the e2e test templates) so dependency upgrades cannot silently
// change it.
// writeSelfSignedCerts creates a small self-signed CA and client certificate
// key pair in dir (like the e2e harness renders tests/tls/*.conf.tpl with a
// real TEST_DIR) and returns their paths.
func writeSelfSignedCerts(t *testing.T, dir string) (caPath, keyPath, certPath string) {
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
	keyPath = encodeKey("client.key", clientKey)

	return caPath, keyPath, certPath
}

func TestConfigCompat(t *testing.T) {
	t.Run("DefaultConfigRoundTrip", func(t *testing.T) {
		data, err := DefaultConfigTOML()
		require.NoError(t, err)
		require.NotEmpty(t, data)

		cfg, err := ReadConfig(writeConfig(t, string(data)), true)
		require.NoError(t, err)

		assert.Equal(t, int64(1<<30), cfg.Data.MinFree.Value())
		assert.EqualValues(t, 0, cfg.Data.MaxSize.Value())
		assert.Len(t, cfg.Logging, 1)
		assert.Len(t, cfg.Upload, 2)

		// the default config carries the insert batching and dedup keys on
		// both default uploaders
		for _, name := range []string{"graphite", "graphite_index"} {
			require.Contains(t, cfg.Upload, name)
			u := cfg.Upload[name]
			assert.Equal(t, 100, u.MaxFilesPerInsert)
			assert.Equal(t, int64(256<<20), u.MaxBytesPerInsert.Value())
			require.NotNil(t, u.InsertDeduplicationToken)
			assert.True(t, *u.InsertDeduplicationToken)
		}
		assert.NotContains(t, cfg.Upload, "graphite_tree")

		idx := cfg.Upload["graphite_index"]
		require.NotNil(t, idx)
		assert.Equal(t, "index", idx.Type)
		assert.Equal(t, "graphite_index", idx.TableName)
	})

	t.Run("ScalarShapes", func(t *testing.T) {
		// max-size as a bare integer zero, chunk-max-size with a "16m"
		// suffix and an empty chunk-auto-interval, as written by hand in
		// existing user configs.
		cfg, err := ReadConfig(writeConfig(t, `
[common]

[data]
path = "/tmp/spool"
chunk-max-size = "16m"
chunk-interval = "1s"
chunk-auto-interval = ""
max-size = 0
min-free = 1073741824

[[logging]]
file = "stderr"
level = "debug"
`), true)
		require.NoError(t, err)

		assert.EqualValues(t, 0, cfg.Data.MaxSize.Value())
		assert.Equal(t, int64(1<<24), cfg.Data.ChunkMaxSize.Value())
		assert.Equal(t, int64(1<<30), cfg.Data.MinFree.Value())
		assert.Zero(t, cfg.Data.AutoInterval.GetInterval(0)) // "" leaves the auto-interval empty
		require.Len(t, cfg.Logging, 1)
		assert.Equal(t, "stderr", cfg.Logging[0].File)
		assert.Equal(t, "debug", cfg.Logging[0].Level)
	})

	t.Run("E2ETemplateShapes", func(t *testing.T) {
		dir := t.TempDir()
		caPath, keyPath, certPath := writeSelfSignedCerts(t, dir)
		// Mirrors tests/tls/carbon-clickhouse.conf.tpl (including an upload
		// section with TLS subtables and an array-of-tables); placeholders
		// rendered with real temp paths, as the e2e harness does.
		cfg, err := ReadConfig(writeConfig(t, fmt.Sprintf(`
[common]

[data]
path = %q
chunk-max-size = 128
chunk-interval = "5s"
chunk-auto-interval = ""

[upload.graphite_index]
type = "index"
table = "graphite_index"
url = "http://127.0.0.1:8123/"
timeout = "2m30s"
cache-ttl = "1h"
disable-daily-index = true

[upload.graphite]
type = "points"
table = "graphite"
url = "https://127.0.0.1:8443/"
timeout = "2m30s"
zero-timestamp = true

[upload.graphite.tls]
ca-cert = [ %q ]
server-name = "localhost"
insecure-skip-verify = false

[[upload.graphite.tls.certificates]]
key = %q
cert = %q

[tcp]
listen = "127.0.0.1:0"
enabled = true
drop-future = "0s"
drop-past = "0s"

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

[logging]
file = %q
level = "debug"
`, filepath.Join(dir, "spool"), caPath, keyPath, certPath, filepath.Join(dir, "carbon-clickhouse.log"))), true)
		require.NoError(t, err)

		// the single-bracket [logging] header is rewritten to [[logging]]
		require.Len(t, cfg.Logging, 1)
		assert.Equal(t, filepath.Join(dir, "carbon-clickhouse.log"), cfg.Logging[0].File)
		assert.Equal(t, "debug", cfg.Logging[0].Level)

		require.Len(t, cfg.Upload, 2)
		require.Contains(t, cfg.Upload, "graphite")
		require.NotNil(t, cfg.Upload["graphite"].TLS)
		require.Len(t, cfg.Upload["graphite"].TLS.Certificates, 1)
		assert.Equal(t, []string{caPath}, cfg.Upload["graphite"].TLS.CACertFiles)

		assert.EqualValues(t, 128, cfg.Data.ChunkMaxSize.Value())
		assert.Equal(t, 5*time.Second, cfg.Data.FileInterval.Value())
	})
}
