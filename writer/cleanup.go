package writer

import (
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	"go.uber.org/zap"
)

// Cleanup removes filename and its "_"-prefixed markers from all table
// directories when every upload destination holds such a marker. It returns
// true if filename was removed.
func Cleanup(filename string, tables []string) (bool, error) {
	if len(tables) == 0 {
		return false, fmt.Errorf("upload destination list is empty")
	}

	d, fn := filepath.Split(filename)

	for _, t := range tables {
		if _, err := os.Stat(filepath.Join(d, t, "_"+fn)); os.IsNotExist(err) {
			// file not finished
			return false, nil
		}
	}

	err := os.Remove(filename)
	if err != nil {
		return false, err
	}

	for _, t := range tables {
		err = os.Remove(filepath.Join(d, t, "_"+fn))
		if err != nil {
			return true, err
		}
	}

	return true, nil
}

// allUploaded reports whether every table directory holds the "_"-prefixed
// marker for fn, i.e. all uploaders finished the chunk.
func allUploaded(dir, fn string, tables []string) bool {
	if len(tables) == 0 {
		return false
	}

	for _, t := range tables {
		if _, err := os.Stat(filepath.Join(dir, t, "_"+fn)); err != nil {
			return false
		}
	}

	return true
}

// Uploaded is called by an uploader after it uploaded a chunk and marked it
// finished in its table directory. name is the base name of the file
// (e.g. "default.123" or "default.123.lz4"). When all tables hold a
// "_"-prefixed marker for name, the chunk and its markers are removed and its
// size is released from the spool accounting.
//
// It is safe to call concurrently with the Cleanup sweep: a caller that lost
// the race to remove the file sees it already gone and releases nothing, so
// each removed chunk is released exactly once.
func (w *Writer) Uploaded(name string) {
	full := filepath.Join(w.path, name)

	fi, err := os.Stat(full)
	if err != nil {
		if !os.IsNotExist(err) {
			w.logger.Warn("stat failed", zap.String("filename", name), zap.Error(err))
		}
		// already gone (removed by the sweep): nothing to release
		return
	}
	size := fi.Size()

	removed, err := Cleanup(full, w.uploaders)
	if err != nil {
		w.logger.Warn("cleanup failed", zap.String("filename", name), zap.Error(err))
	}
	if removed && w.acct != nil {
		w.acct.Release(size)
	}
}

// Cleanup is the self-healing spool sweep. It removes chunks that all
// uploaders finished (releasing their size from the spool accounting),
// re-creates upload symlinks that were lost (e.g. on ENOSPC) for chunks that
// are not in progress, and removes broken symlinks in the table directories.
// Per-file errors are logged; the sweep continues with the next file.
func (w *Writer) Cleanup() error {
	// check and create table directories
	for _, t := range w.uploaders {
		dir := filepath.Join(w.path, t)
		if fi, err := os.Stat(dir); err == nil {
			if !fi.IsDir() {
				w.logger.Warn("not a directory", zap.String("path", dir))
			}
			continue
		} else if !os.IsNotExist(err) {
			w.logger.Warn("stat table dir failed", zap.String("path", dir), zap.Error(err))
			continue
		}

		if err := os.Mkdir(dir, 0755); err != nil && !os.IsExist(err) {
			w.logger.Warn("mkdir failed", zap.String("path", dir), zap.Error(err))
		}
	}

	flist, err := os.ReadDir(w.path)
	if err != nil {
		w.logger.Error("ReadDir failed", zap.Error(err))
		return err
	}

	unhandledCount := 0
	for _, f := range flist {
		if f.IsDir() || !strings.HasPrefix(f.Name(), "default.") {
			continue
		}
		unhandledCount++
	}

	// remove finished chunks, re-link the rest
	for _, f := range flist {
		if f.IsDir() || !strings.HasPrefix(f.Name(), "default.") {
			continue
		}

		name := f.Name()
		full := filepath.Join(w.path, name)

		if w.IsInProgress(full) {
			// the file currently being written is never touched
			continue
		}

		if !allUploaded(w.path, name, w.uploaders) {
			// the chunk is not finished everywhere: make sure every table has
			// its symlink (idempotent; repairs links lost on ENOSPC)
			if err := Link(full, w.uploaders); err != nil {
				w.logger.Warn("relink failed", zap.String("filename", name), zap.Error(err))
			}
			continue
		}

		// the chunk is uploaded everywhere: stat it before removal so its
		// size can be released from the spool accounting
		var size int64
		if fi, err := os.Stat(full); err == nil {
			size = fi.Size()
		} else if !os.IsNotExist(err) {
			w.logger.Warn("stat before remove failed", zap.String("filename", name), zap.Error(err))
		}

		removed, err := Cleanup(full, w.uploaders)
		if removed {
			unhandledCount--
			if w.acct != nil {
				w.acct.Release(size)
			}
		}
		if err != nil {
			// the chunk file is gone but some markers remain; keep going
			w.logger.Warn("cleanup failed", zap.String("filename", name), zap.Error(err))
		}
	}
	atomic.StoreUint32(&w.stat.unhandled, uint32(unhandledCount))

	// remove broken links
	for _, t := range w.uploaders {
		tableFiles, err := os.ReadDir(filepath.Join(w.path, t))
		if err != nil {
			w.logger.Error("ReadDir failed", zap.String("table", t), zap.Error(err))
			continue
		}

		for _, f := range tableFiles {
			full := filepath.Join(w.path, t, f.Name())
			_, err := filepath.EvalSymlinks(full)
			if err != nil {
				w.logger.Info("remove broken link", zap.String("filename", full))
				if err := os.Remove(full); err != nil {
					w.logger.Warn("remove broken link failed", zap.String("filename", full), zap.Error(err))
				}
			}
		}
	}

	return nil
}
