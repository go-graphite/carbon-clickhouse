package uploader

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeduplicationToken(t *testing.T) {
	// expectation computed independently from the documented token format:
	// lowercase hex sha256 of uploaderName + "\n" + sorted base names joined by "\n"
	// ("default.12.lz4" sorts before "default.3" because '1' < '3')
	want := sha256.Sum256([]byte("graphite\n" + "default.12.lz4\ndefault.3"))
	wantHex := hex.EncodeToString(want[:])

	got := deduplicationToken("graphite", []string{"/d/default.12.lz4", "/d/default.3"})
	assert.Equal(t, wantHex, got)

	// permutation of the input (and of directory prefixes) does not change it
	assert.Equal(t, wantHex, deduplicationToken("graphite", []string{"/other/default.3", "/d/default.12.lz4"}))

	// a different uploader name gives a different token
	assert.NotEqual(t, wantHex, deduplicationToken("graphite_tree", []string{"/d/default.12.lz4", "/d/default.3"}))

	// 64 lowercase hex chars
	require.Len(t, got, 64)
	assert.Regexp(t, `^[0-9a-f]{64}$`, got)
}

func TestDedTokenDisabled(t *testing.T) {
	off := false
	on := true

	base := &Base{
		name:   "graphite",
		config: &Config{InsertDeduplicationToken: &off},
	}
	assert.Equal(t, "", base.dedupToken([]string{"/d/default.3"}))

	// an absent key (nil pointer) counts as enabled
	base.config.InsertDeduplicationToken = nil
	assert.NotEmpty(t, base.dedupToken([]string{"/d/default.3"}))

	// an explicit true also yields a token
	base.config.InsertDeduplicationToken = &on
	assert.NotEmpty(t, base.dedupToken([]string{"/d/default.3"}))
}
