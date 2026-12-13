package uploader

import (
	"fmt"
	"net/http"
	"net/url"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/config"
)

type Config struct {
	Type                 string              `toml:"type"`  // points, series, points-reverse, series-reverse
	TableName            string              `toml:"table"` // keep empty for same as key
	Timeout              *config.Duration    `toml:"timeout"`
	Date                 string              `toml:"date"` // for tree table
	TreeDate             time.Time           `toml:"-"`
	ZeroTimestamp        bool                `toml:"zero-timestamp"` // for points, points-reverse tables
	TLS                  *config.TLS         `toml:"tls"`            // for secure connection to uploader
	Threads              int                 `toml:"threads"`
	URL                  string              `toml:"url"`
	CacheTTL             *config.Duration    `toml:"cache-ttl"`
	IgnoredPatterns      []string            `toml:"ignored-patterns,omitempty"` // points, points-reverse
	CompressData         bool                `toml:"compress-data"`              // compress data while sending to clickhouse
	IgnoredTaggedMetrics []string            `toml:"ignored-tagged-metrics"`     // for tagged table; create only `__name__` tag for these metrics and ignore others
	Hash                 string              `toml:"hash"`                       // in index uploader store hash in memory instead of full metric
	DisableDailyIndex    bool                `toml:"disable-daily-index"`        // do not calculate and upload daily index to ClickHouse
	hashFunc             func(string) string `toml:"-"`
	client               *http.Client        `toml:"-"`
	// insecure options found while parsing tls, kept for the caller to report
	// once a real logger exists (see TLSWarnings)
	tlsWarnings []string `toml:"-"`
}

// TLSWarnings returns the warnings produced while parsing the [tls] section,
// for example insecure-skip-verify = true. They are not logged here: the config
// is parsed before zapwriter.ApplyConfig installs the real logger and
// -check-config never installs one, so logging from Parse() would be lost in a
// nop sink. The caller reports them after the logger is up.
func (cfg *Config) TLSWarnings() []string {
	return cfg.tlsWarnings
}

func (cfg *Config) Parse() error {
	var err error

	if cfg.Date != "" {
		cfg.TreeDate, err = time.ParseInLocation("2006-01-02", cfg.Date, time.Local)
		if err != nil {
			return err
		}
	}

	if cfg.Timeout == nil {
		cfg.Timeout = &config.Duration{Duration: time.Minute}
	}

	var known bool
	cfg.hashFunc, known = knownHash[cfg.Hash]
	if !known {
		return fmt.Errorf("unknown hash function %#v", cfg.Hash)
	}

	cfg.client = &http.Client{
		Timeout: cfg.Timeout.Value(),
	}
	if cfg.TLS != nil {
		p, err := url.Parse(cfg.URL)
		if err != nil {
			cfg.client = nil
			return fmt.Errorf("uploader url %q: %w", cfg.URL, err)
		}
		// TLS options cannot have any effect on a plaintext connection, so a
		// tls block under a non-https url is a configuration error instead of
		// a warning (the warning went through a logger that is not wired up
		// yet while the config is parsed, so it was never seen)
		if p.Scheme != "https" {
			cfg.client = nil
			return fmt.Errorf("uploader [tls] section requires an https url, %q scheme is unsupported (url %q)", p.Scheme, cfg.URL)
		}
		tlsConfig, warns, err := config.ParseClientTLSConfig(cfg.TLS)
		if err != nil {
			return err
		}
		cfg.client.Transport = &http.Transport{
			TLSClientConfig: tlsConfig,
		}
		cfg.tlsWarnings = warns
	}

	return nil
}
