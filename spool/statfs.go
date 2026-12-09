package spool

import (
	"golang.org/x/sys/unix"
)

// StatfsFree returns the number of bytes available to unprivileged users on
// the filesystem containing path (Bavail * Bsize).
func StatfsFree(path string) (uint64, error) {
	var st unix.Statfs_t
	if err := unix.Statfs(path, &st); err != nil {
		return 0, err
	}
	return st.Bavail * uint64(st.Bsize), nil
}
