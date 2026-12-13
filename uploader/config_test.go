package uploader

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

	"github.com/BurntSushi/toml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func writeSelfSignedCerts(t *testing.T, dir string) (caPath, keyPath, certPath string) {
	t.Helper()

	newKey := func() *ecdsa.PrivateKey {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		require.NoError(t, err)
		return key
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

	clientDERKey, err := x509.MarshalECPrivateKey(clientKey)
	require.NoError(t, err)
	keyPath = filepath.Join(dir, "client.key")
	require.NoError(t, os.WriteFile(keyPath, pem.EncodeToMemory(&pem.Block{Type: "EC PRIVATE KEY", Bytes: clientDERKey}), 0o600))

	return caPath, keyPath, certPath
}

// TestTLSBlockNonHTTPSRejected pins that a [tls] block under a non-https url
// is a config error: TLS options silently ignored for a plaintext connection
// are a security contradiction, and the previous warning went through a
// logger that is not wired up during config parsing (so nobody saw it).

func TestTLSBlockNonHTTPSRejected(t *testing.T) {
	caPath, keyPath, certPath := writeSelfSignedCerts(t, t.TempDir())

	tlsConfig := func(url string) string {
		return fmt.Sprintf(`
type = "points"
url = %q

[tls]
ca-cert = [ %q ]
server-name = "localhost"

[[tls.certificates]]
key = %q
cert = %q
`, url, caPath, keyPath, certPath)
	}

	t.Run("HTTPRejected", func(t *testing.T) {
		var cfg Config
		require.NoError(t, toml.Unmarshal([]byte(tlsConfig("http://127.0.0.1:8123/")), &cfg))

		err := cfg.Parse()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "tls")
		assert.Contains(t, err.Error(), "https")
		assert.Contains(t, err.Error(), `"http"`)
		assert.Nil(t, cfg.client, "a rejected config must not hand back a half-built client")
	})

	// the check is an allow-list of exactly one scheme: every non-https
	// scheme must fail, not only the common ones (a future refactor to a
	// "https" prefix test would let some of these through)
	t.Run("EveryNonHTTPSSchemeRejected", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			url  string
			want string
		}{
			{"unix", "unix:///var/run/clickhouse.sock", `"unix"`},
			{"clickhouse", "clickhouse://127.0.0.1:8123/", `"clickhouse"`},
			{"empty", "", `""`},
			{"malformed", "http://127.0.0.1:8123/%zz", "invalid URL"},
			{"https-prefixed non-scheme", "httpsomething://127.0.0.1/", `"httpsomething"`},
		} {
			t.Run(tc.name, func(t *testing.T) {
				var cfg Config
				require.NoError(t, toml.Unmarshal([]byte(tlsConfig(tc.url)), &cfg))

				err := cfg.Parse()
				require.Error(t, err)
				assert.Contains(t, err.Error(), tc.want)
				assert.Nil(t, cfg.client, "a rejected config must not hand back a half-built client")
			})
		}
	})

	t.Run("HTTPSAccepted", func(t *testing.T) {
		var cfg Config
		require.NoError(t, toml.Unmarshal([]byte(tlsConfig("https://127.0.0.1:8443/")), &cfg))

		require.NoError(t, cfg.Parse())
		require.NotNil(t, cfg.client)
		assert.NotNil(t, cfg.client.Transport, "tls options must be installed for https")
	})

	// url.Parse lowercases the scheme, so the mixed-case form is https too
	t.Run("UppercaseHTTPSAccepted", func(t *testing.T) {
		var cfg Config
		require.NoError(t, toml.Unmarshal([]byte(tlsConfig("HTTPS://127.0.0.1:8443/")), &cfg))

		require.NoError(t, cfg.Parse())
		assert.NotNil(t, cfg.client.Transport, "tls options must be installed for https")
	})

	t.Run("HTTPWithoutTLSAccepted", func(t *testing.T) {
		var cfg Config
		require.NoError(t, toml.Unmarshal([]byte(`
type = "points"
url = "http://127.0.0.1:8123/"
`), &cfg))

		require.NoError(t, cfg.Parse())
		require.NotNil(t, cfg.client)
		assert.Nil(t, cfg.client.Transport)
	})
}

// TestTLSWarningsCollected pins that the [tls] parse warnings are kept on the
// uploader config instead of being logged: an uploader config is parsed before
// zapwriter.ApplyConfig installs the real logger (-check-config never installs
// one at all), so logging from Parse() lands in a nop sink. insecure-skip-verify
// = true was therefore accepted with zero feedback.
func TestTLSWarningsCollected(t *testing.T) {
	caPath, keyPath, certPath := writeSelfSignedCerts(t, t.TempDir())

	parse := func(t *testing.T, insecureSkipVerify string) *Config {
		t.Helper()
		var cfg Config
		require.NoError(t, toml.Unmarshal([]byte(fmt.Sprintf(`
type = "points"
url = "https://127.0.0.1:8443/"

[tls]
ca-cert = [ %q ]
server-name = "localhost"
insecure-skip-verify = %s

[[tls.certificates]]
key = %q
cert = %q
`, caPath, insecureSkipVerify, keyPath, certPath)), &cfg))
		require.NoError(t, cfg.Parse())
		return &cfg
	}

	t.Run("InsecureSkipVerify", func(t *testing.T) {
		cfg := parse(t, "true")

		warns := cfg.TLSWarnings()
		require.Len(t, warns, 1)
		assert.Contains(t, warns[0], "InsecureSkipVerify is set to true")
	})

	t.Run("SecureConfigHasNoWarnings", func(t *testing.T) {
		cfg := parse(t, "false")
		assert.Empty(t, cfg.TLSWarnings())
	})
}
