package uploader

import (
	"crypto/sha256"
	"encoding/hex"
	"path/filepath"
	"sort"
	"strings"
)

// deduplicationToken returns the deduplication token for a batch of spool
// files: the lowercase hex SHA-256 of uploaderName + "\n" + the sorted base
// names of the files joined by "\n". The same file set always yields the same
// token, independent of the input order; different files or a different
// uploader yield a different token.
func deduplicationToken(uploaderName string, filenames []string) string {
	names := make([]string, len(filenames))
	for i, fn := range filenames {
		names[i] = filepath.Base(fn)
	}
	sort.Strings(names)

	sum := sha256.Sum256([]byte(uploaderName + "\n" + strings.Join(names, "\n")))
	return hex.EncodeToString(sum[:])
}

// dedupToken returns the deduplication token for a batch of spool files, or
// "" when insert-deduplication-token is explicitly disabled; an absent key
// (nil pointer) counts as enabled.
func (u *Base) dedupToken(filenames []string) string {
	if u.config.InsertDeduplicationToken != nil && !*u.config.InsertDeduplicationToken {
		return ""
	}
	return deduplicationToken(u.name, filenames)
}
