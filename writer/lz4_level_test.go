package writer

import (
	"testing"

	"github.com/pierrec/lz4/v4"
)

// TestLz4CompressionLevelMapping pins the exact config-value to lz4-v4-level
// mapping of lz4CompressionLevel: 0 and any negative value map to lz4.Fast,
// 1..9 map 1:1 to lz4.Level1..lz4.Level9, and anything above 9 is clamped
// to lz4.Level9. Out-of-range values are clamped, not rejected, so existing
// installations still start after the upgrade (with a Warn log in New).
func TestLz4CompressionLevelMapping(t *testing.T) {
	tests := []struct {
		level int
		want  lz4.CompressionLevel
	}{
		{0, lz4.Fast},
		{1, lz4.Level1},
		{9, lz4.Level9},
		{17, lz4.Level9},
		{-3, lz4.Fast},
	}

	for _, tt := range tests {
		if got := lz4CompressionLevel(tt.level); got != tt.want {
			t.Errorf("lz4CompressionLevel(%d) = %d, want %d", tt.level, got, tt.want)
		}
	}
}
