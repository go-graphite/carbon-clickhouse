package carbon

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// writeConfigFile puts content into a config file inside t.TempDir and
// returns its path.
func writeConfigFile(t *testing.T, content string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "carbon-clickhouse.conf")
	require.NoError(t, os.WriteFile(path, []byte(content), 0o644))
	return path
}

// TestConfigMaxConnections pins the max-connection-cap defaults and the
// negative-value rejection for every receiver that carries the cap.
func TestConfigMaxConnections(t *testing.T) {
	t.Run("defaults", func(t *testing.T) {
		cfg, err := ReadConfig(writeConfigFile(t, `
[tcp]
enabled = false

[pickle]
enabled = false
`), true)
		require.NoError(t, err)
		assert.EqualValues(t, 1024, cfg.Tcp.MaxConnections)
		assert.EqualValues(t, 1024, cfg.Pickle.MaxConnections)
	})

	t.Run("negative is rejected", func(t *testing.T) {
		cfg, err := ReadConfig(writeConfigFile(t, `
[tcp]
enabled = false
max-connections = -1
`), true)
		require.Error(t, err)
		assert.Nil(t, cfg)

		_, err = ReadConfig(writeConfigFile(t, `
[pickle]
enabled = false
max-connections = -1
`), true)
		require.Error(t, err)
	})
}
