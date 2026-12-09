package uploader

import (
	"testing"
	"time"

	"github.com/BurntSushi/toml"
	"github.com/lomik/carbon-clickhouse/helper/config"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestIgnoredOptions(t *testing.T) {
	hour := config.Duration{Duration: time.Hour}

	testCases := []struct {
		name string
		cfg  Config
		want []string
	}{
		{
			name: "indexIgnoresZeroTimestamp",
			cfg:  Config{Type: "index", ZeroTimestamp: true},
			want: []string{"zero-timestamp"},
		},
		{
			name: "pointsIgnoresHashAndDailyPrewrite",
			cfg:  Config{Type: "points", Hash: "city64", DailyPrewrite: &hour},
			want: []string{"daily-prewrite", "hash"},
		},
		{
			name: "taggedUsesZeroTimestamp",
			cfg:  Config{Type: "tagged", ZeroTimestamp: true},
		},
		{
			name: "taggedUsesIgnoredTaggedMetrics",
			cfg:  Config{Type: "tagged", IgnoredTaggedMetrics: []string{"some.metric"}},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, ignoredOptions(&tc.cfg))
		})
	}

	// parse() sets the daily-prewrite default for index and tagged, so a
	// parsed config must not report it as ignored (Review Focus 5)
	for _, typ := range []string{"index", "tagged"} {
		t.Run("parsed"+typ, func(t *testing.T) {
			var cfg Config
			require.NoError(t, toml.Unmarshal([]byte(`type = "`+typ+`"`), &cfg))
			require.NoError(t, cfg.Parse())

			assert.Empty(t, ignoredOptions(&cfg))
		})
	}
}

func TestUploaderConfigDefaults(t *testing.T) {
	t.Run("DefaultsApplied", func(t *testing.T) {
		var cfg Config
		require.NoError(t, toml.Unmarshal([]byte(`type = "points"`), &cfg))
		require.NoError(t, cfg.Parse())

		assert.Equal(t, 100, cfg.MaxFilesPerInsert)
		assert.Equal(t, int64(256<<20), cfg.MaxBytesPerInsert.Value())
		require.NotNil(t, cfg.InsertDeduplicationToken)
		assert.True(t, *cfg.InsertDeduplicationToken)
	})

	t.Run("ExplicitValuesPreserved", func(t *testing.T) {
		var cfg Config
		require.NoError(t, toml.Unmarshal([]byte(`
type = "points"
max-files-per-insert = 5
max-bytes-per-insert = "1k"
insert-deduplication-token = false
`), &cfg))
		require.NoError(t, cfg.Parse())

		assert.Equal(t, 5, cfg.MaxFilesPerInsert)
		assert.Equal(t, int64(1<<10), cfg.MaxBytesPerInsert.Value())
		require.NotNil(t, cfg.InsertDeduplicationToken)
		assert.False(t, *cfg.InsertDeduplicationToken)
	})

	t.Run("NonPositiveValuesFallBackToDefaults", func(t *testing.T) {
		enabled := true
		cfg := &Config{
			Type:                     "points",
			MaxFilesPerInsert:        -1,
			InsertDeduplicationToken: &enabled,
		}
		require.NoError(t, cfg.Parse())

		assert.Equal(t, 100, cfg.MaxFilesPerInsert)
		assert.Equal(t, int64(256<<20), cfg.MaxBytesPerInsert.Value())
		assert.True(t, *cfg.InsertDeduplicationToken)
	})
}

func TestDailyPrewriteDefault(t *testing.T) {
	// index and tagged get the 1h default; other uploaders stay nil
	for _, typ := range []string{"index", "tagged"} {
		t.Run(typ, func(t *testing.T) {
			var cfg Config
			require.NoError(t, toml.Unmarshal([]byte(`type = "`+typ+`"`), &cfg))
			require.NoError(t, cfg.Parse())

			require.NotNil(t, cfg.DailyPrewrite)
			assert.Equal(t, time.Hour, cfg.DailyPrewrite.Value())
		})
	}

	var cfg Config
	require.NoError(t, toml.Unmarshal([]byte(`type = "points"`), &cfg))
	require.NoError(t, cfg.Parse())

	assert.Nil(t, cfg.DailyPrewrite)
}

func TestDailyPrewriteValidation(t *testing.T) {
	for _, v := range []string{"-1s", "24h", "25h"} {
		var cfg Config
		require.NoError(t, toml.Unmarshal([]byte("type = \"index\"\ndaily-prewrite = \""+v+"\""), &cfg))
		err := cfg.Parse()
		require.Error(t, err)
		assert.Contains(t, err.Error(), "daily-prewrite must be >= 0 and < 24h")
	}

	for _, tc := range []struct {
		in   string
		want time.Duration
	}{
		{"0", 0},
		{"1h", time.Hour},
		{"23h", 23 * time.Hour},
	} {
		var cfg Config
		require.NoError(t, toml.Unmarshal([]byte("type = \"index\"\ndaily-prewrite = \""+tc.in+"\""), &cfg))
		require.NoError(t, cfg.Parse())
		require.NotNil(t, cfg.DailyPrewrite)
		assert.Equal(t, tc.want, cfg.DailyPrewrite.Value())
	}
}
