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

	"github.com/lomik/zapwriter"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestConfigTLSWarnings pins that insecure [tls] options found while parsing
// an uploader are collected on the carbon config, named after the uploader they
// came from, instead of being logged into a logger that is not installed yet
// (zapwriter.ApplyConfig runs after the parse, and -check-config never installs
// one). One entry per insecure uploader: no warning may be lost or duplicated
// when several uploaders carry a [tls] section.
func TestConfigTLSWarnings(t *testing.T) {
	caPath, keyPath, certPath := writeSelfSignedCerts(t, t.TempDir())

	upload := func(name, insecureSkipVerify string) string {
		return fmt.Sprintf(`
[upload.%s]
type = "points"
table = %q
url = "https://127.0.0.1:8443/"

[upload.%s.tls]
ca-cert = [ %q ]
server-name = "localhost"
insecure-skip-verify = %s

[[upload.%s.tls.certificates]]
key = %q
cert = %q
`, name, name, name, caPath, insecureSkipVerify, name, keyPath, certPath)
	}

	t.Run("NamedAndSorted", func(t *testing.T) {
		cfg, err := ReadConfig(writeConfig(t, upload("graphite_tree", "true")+
			upload("graphite", "true")+
			upload("graphite_index", "false")), true)
		require.NoError(t, err)

		warns := cfg.TLSWarnings
		require.Len(t, warns, 2, "one warning per insecure uploader, the secure one none")
		assert.Contains(t, warns[0], `upload "graphite":`)
		assert.Contains(t, warns[0], "InsecureSkipVerify is set to true")
		assert.Contains(t, warns[1], `upload "graphite_tree":`)
		assert.Contains(t, warns[1], "InsecureSkipVerify is set to true")
	})

	t.Run("NoTLSMeansNoWarnings", func(t *testing.T) {
		cfg, err := ReadConfig(writeConfig(t, `
[upload.graphite]
type = "points"
url = "http://127.0.0.1:8123/"
`), true)
		require.NoError(t, err)

		assert.Empty(t, cfg.TLSWarnings)
	})

	t.Run("ParsingDoesNotLog", func(t *testing.T) {
		// the warnings must come out through the logger main installs, not
		// from the parse itself: a leftover logger call in the parse would
		// warn a second time (and be lost under -check-config)
		defer zapwriter.Test()()

		cfg, err := ReadConfig(writeConfig(t, upload("graphite", "true")), true)
		require.NoError(t, err)

		// the parse must actually produce the warning the rest of this
		// test guards, or the assertions below would pass vacuously
		require.NotEmpty(t, cfg.TLSWarnings, "fixture: the insecure config must produce a TLS warning")

		// assert on the warning TEXT, not on an empty buffer: the
		// zapwriter test buffer is process-global, and goroutines left
		// over from other tests (the app spool tests start real
		// uploaders) may log into the same capture window. A parse-time
		// logger call would emit the warning itself; foreign entries
		// never contain it. Both the option name and the historical
		// parse-side message text are pinned.
		logged := zapwriter.TestString()
		assert.NotContains(t, logged, "InsecureSkipVerify", "config parsing must not log its own warnings")
		assert.NotContains(t, logged, "insecure options detected, while parsing HTTP Client TLS Config",
			"config parsing must not log its own warnings")
	})
}

// writeSelfSignedCerts creates a small self-signed CA and client certificate
// key pair in dir, the shape ParseClientTLSConfig accepts.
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

	return caPath, encodeKey("client.key", clientKey), certPath
}

// writeConfig writes content to a temporary config file and returns its path.
func writeConfig(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "carbon-clickhouse.conf")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	return path
}
