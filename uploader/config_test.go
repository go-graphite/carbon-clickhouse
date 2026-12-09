package uploader

import (
	"testing"

	"github.com/BurntSushi/toml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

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
