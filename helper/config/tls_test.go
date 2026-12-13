package config

import (
	"crypto/tls"
	"testing"

	"github.com/stretchr/testify/assert"
)

func TestParseTLSVersion(t *testing.T) {
	tests := []struct {
		name    string
		version string
		want    uint16
		wantErr bool
	}{
		{name: "TLS1.0", version: "TLS1.0", want: tls.VersionTLS10, wantErr: false},
		{name: "TLS1.0 with spaces", version: "TLS 1.0", want: tls.VersionTLS10, wantErr: false},
		{name: "TLS10", version: "TLS10", want: tls.VersionTLS10, wantErr: false},
		{name: "TLS10 with spaces", version: "TLS 10", want: tls.VersionTLS10, wantErr: false},
		{name: "VersionTLS10", version: "VersionTLS10", want: tls.VersionTLS10, wantErr: false},
		{name: "Version TLS1.0", version: "Version TLS1.0", want: tls.VersionTLS10, wantErr: false},
		{name: "VersionTLS11", version: "VersionTLS11", want: tls.VersionTLS11, wantErr: false},
		{name: "VersionTLS12", version: "VersionTLS12", want: tls.VersionTLS12, wantErr: false},
		{name: "TLS13", version: "TLS13", want: tls.VersionTLS13, wantErr: false},
		{name: "Invalid version should err", version: "something", want: 0, wantErr: true},
		{name: "unsupported version should err", version: "VersionSSL30", want: 0, wantErr: true},
		{name: "empty version returns latest", version: "", want: tls.VersionTLS13, wantErr: false},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got, err := ParseTLSVersion(tt.version)
			if tt.wantErr {
				assert.Error(t, err)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.want, got)
		})
	}
}

func TestCipherSuitesToUint16(t *testing.T) {
	secure := tls.CipherSuites()[0]
	secure2 := tls.CipherSuites()[1]
	insecure := tls.InsecureCipherSuites()[0]
	insecure2 := tls.InsecureCipherSuites()[1]

	tests := []struct {
		name         string
		in           []string
		wantIDs      []uint16
		wantWarnings []string
		wantErr      []string
	}{
		{name: "empty", in: nil, wantIDs: []uint16{}},
		{
			name:    "secure only",
			in:      []string{secure.Name, secure2.Name},
			wantIDs: []uint16{secure.ID, secure2.ID},
		},
		{
			name:         "one insecure",
			in:           []string{secure.Name, insecure.Name},
			wantIDs:      []uint16{secure.ID, insecure.ID},
			wantWarnings: []string{"insecure cipher suites configured: " + insecure.Name + "; not recommended in production"},
		},
		{
			name:         "two insecure, only configured ones are named",
			in:           []string{insecure.Name, secure.Name, insecure2.Name},
			wantIDs:      []uint16{insecure.ID, secure.ID, insecure2.ID},
			wantWarnings: []string{"insecure cipher suites configured: " + insecure.Name + ", " + insecure2.Name + "; not recommended in production"},
		},
		{
			name:    "unknown lists supported suites",
			in:      []string{"TLS_NOPE"},
			wantErr: []string{"unknown cipher specified: TLS_NOPE", secure.Name, secure2.Name, "insecure"},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ids, warns, err := CipherSuitesToUint16(tt.in)
			if tt.wantErr != nil {
				assert.Error(t, err)
				for _, s := range tt.wantErr {
					assert.Contains(t, err.Error(), s)
				}
				// insecure suite names must not be listed as supported
				assert.NotContains(t, err.Error(), insecure.Name)
				return
			}
			assert.NoError(t, err)
			assert.Equal(t, tt.wantIDs, ids)
			assert.Equal(t, tt.wantWarnings, warns)
		})
	}
}
