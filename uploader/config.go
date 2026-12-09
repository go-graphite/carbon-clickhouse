package uploader

import (
	"fmt"
	"net/http"
	"net/url"
	"time"

	"go.uber.org/zap"

	"github.com/lomik/zapwriter"

	"github.com/lomik/carbon-clickhouse/helper/config"
)

type Config struct {
	Type                 string           `toml:"type"`  // points, series, points-reverse, series-reverse
	TableName            string           `toml:"table"` // keep empty for same as key
	Timeout              *config.Duration `toml:"timeout"`
	Date                 string           `toml:"date"` // for tree table
	TreeDate             time.Time        `toml:"-"`
	ZeroTimestamp        bool             `toml:"zero-timestamp"` // for points, points-reverse tables
	TLS                  *config.TLS      `toml:"tls"`            // for secure connection to uploader
	Threads              int              `toml:"threads"`
	URL                  string           `toml:"url"`
	CacheTTL             *config.Duration `toml:"cache-ttl"`
	IgnoredPatterns      []string         `toml:"ignored-patterns,omitempty"` // points, points-reverse
	CompressData         bool             `toml:"compress-data"`              // compress data while sending to clickhouse
	IgnoredTaggedMetrics []string         `toml:"ignored-tagged-metrics"`     // for tagged table; create only `__name__` tag for these metrics and ignore others
	Hash                 string           `toml:"hash"`                       // in index uploader store hash in memory instead of full metric
	DisableDailyIndex    bool             `toml:"disable-daily-index"`        // do not calculate and upload daily index to ClickHouse
	DailyPrewrite        *config.Duration `toml:"daily-prewrite"`             // for index, tagged tables: spread the next day's daily rows over this window before the day boundary; "0" disables
	MaxFilesPerInsert    int              `toml:"max-files-per-insert"`       // max files combined into one INSERT; 1 disables batching (default 100)
	MaxBytesPerInsert    config.Size      `toml:"max-bytes-per-insert"`       // max input spool bytes combined into one INSERT (default 256m)
	// *bool because TOML cannot tell an absent key from an explicit false
	InsertDeduplicationToken *bool               `toml:"insert-deduplication-token"` // send insert_deduplication_token with every INSERT (default true)
	hashFunc                 func(string) string `toml:"-"`
	client                   *http.Client        `toml:"-"`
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

	if cfg.MaxFilesPerInsert <= 0 {
		cfg.MaxFilesPerInsert = 100
	}

	if cfg.MaxBytesPerInsert <= 0 {
		cfg.MaxBytesPerInsert = config.Size(256 << 20)
	}

	if cfg.InsertDeduplicationToken == nil {
		enabled := true
		cfg.InsertDeduplicationToken = &enabled
	}

	// daily pre-write of the next day's daily rows, only meaningful for the
	// index and tagged uploaders (their Date column changes daily); other
	// uploaders must not get the default, so an explicit value elsewhere is
	// reported by the ignored-option warning
	if cfg.DailyPrewrite == nil && (cfg.Type == "index" || cfg.Type == "tagged") {
		cfg.DailyPrewrite = &config.Duration{Duration: time.Hour}
	}
	if v := cfg.DailyPrewrite.Value(); v < 0 || v >= 24*time.Hour {
		return fmt.Errorf("daily-prewrite must be >= 0 and < 24h, got %q", v)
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
		tlsConfig, warns, err := config.ParseClientTLSConfig(cfg.TLS)
		if err != nil {
			return err
		}
		p, err := url.Parse(cfg.URL)
		if err != nil {
			return err
		}
		if p.Scheme == "https" {
			cfg.client.Transport = &http.Transport{
				TLSClientConfig: tlsConfig,
			}
		} else {
			warns = append(warns, "TLS configurations is ignored because scheme is not HTTPS")
		}
		if len(warns) > 0 {
			logger := zapwriter.Logger("config")
			logger.Warn("insecure options detected, while parsing HTTP Client TLS Config for uploader",
				zap.Strings("warnings", warns),
			)
		}
	}

	return nil
}
