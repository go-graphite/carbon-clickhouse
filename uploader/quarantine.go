package uploader

import (
	"errors"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sync/atomic"

	"go.uber.org/zap"
)

// maxAttempts is how many consecutive attempts the same spool file may fail to
// parse before it is quarantined. A chunk that cannot be parsed is a terminal
// failure: retrying it forever occupies an uploader thread and keeps an
// unreadable chunk in the spool, where the periodic rescan picks it up again
// and again.
const maxAttempts = 3

// quarantineDir is the directory, inside the spool root, that a permanently
// unparseable chunk is moved to. Every spool scanner skips directories
// (writer.LinkAll, writer.Cleanup, Base.scanDir), and only `default.*` files
// are linked or queued, so a quarantined chunk is never re-linked, re-queued
// or re-counted: it stays on disk, under its spool file name, for an operator
// to inspect. Moving it back into the spool root is all it takes to retry it.
const quarantineDir = "quarantine"

// fileParseError marks an upload error as caused by one specific spool file
// that could not be parsed. uploadWorker attributes it to that file (see
// maxAttempts). Errors that belong to no single file - a failing INSERT, a
// failing connection, an aborted upload - are not wrapped: they are the
// transient case, and they keep retrying without quarantining anything.
type fileParseError struct {
	file string // full path of the spool file that failed to parse
	err  error
}

func (e *fileParseError) Error() string { return e.err.Error() }

func (e *fileParseError) Unwrap() error { return e.err }

// uploadFailure marks an error as originating on the INSERT side of the
// upload pipe rather than in the spool file being parsed. The upload
// goroutine closes the pipe reader with it, so the parse loop's next write
// fails with it instead of with a bare transport error. Without the marker,
// a server that rejects the request before consuming its body (auth
// failure, missing table or INSERT grant, quota exceeded, a proxy error)
// makes the parser's next write return io.ErrClosedPipe, which would be
// blamed on the healthy file being parsed and, after maxAttempts of them,
// quarantine it.
type uploadFailure struct {
	err error
}

func (e *uploadFailure) Error() string { return e.err.Error() }

func (e *uploadFailure) Unwrap() error { return e.err }

// isUploadSide reports whether err came from the INSERT side of the pipe
// instead of from the spool file being parsed, and therefore belongs to no
// single file.
//
// Both arms are load-bearing. The upload goroutine marks its own close with
// uploadFailure, but the HTTP transport may close the request body first with
// a plain Close when the server rejects the INSERT before consuming it; that
// close races the marked one and surfaces as a bare io.ErrClosedPipe. Neither
// can come from reading a spool file (RowBinary reads an *os.File).
func isUploadSide(err error) bool {
	var upErr *uploadFailure
	return errors.As(err, &upErr) || errors.Is(err, io.ErrClosedPipe)
}

// failAttempt records one more consecutive parse failure of the spool file fn
// and returns how many there have been in a row.
func (u *Base) failAttempt(fn string) int {
	u.Lock()
	defer u.Unlock()

	if u.attempts == nil {
		u.attempts = make(map[string]int)
	}
	u.attempts[fn]++

	return u.attempts[fn]
}

// clearAttempts forgets the failure history of fn: it was uploaded, vanished
// or was quarantined.
func (u *Base) clearAttempts(fn string) {
	u.Lock()
	delete(u.attempts, fn)
	u.Unlock()
}

// quarantine is the terminal state for a chunk that keeps failing to parse: the
// chunk is moved out of the spool root and counted, and a loud error names it.
// attempts is the observed number of consecutive failed parses that led here.
// It reports whether the chunk left the spool.
func (u *Base) quarantine(logger *zap.Logger, fn string, cause error, attempts int) bool {
	dst, alreadyGone, err := u.quarantineChunk(fn)
	if err != nil {
		// the chunk is still where the periodic rescan finds it: try again
		// on the next attempt rather than losing the data
		logger.Error("quarantine of unparseable spool chunk failed, chunk stays in the spool",
			zap.String("filename", fn),
			zap.Error(cause),
			zap.NamedError("quarantine_error", err),
		)
		return false
	}

	// per-destination counter: two destinations of the same spool that both
	// give up on a chunk each count one quarantine
	atomic.AddUint32(&u.stat.quarantined, 1)
	u.clearAttempts(fn)

	if alreadyGone {
		// another destination of this spool quarantined the chunk first;
		// this uploader's symlink removal below still ran
		logger.Warn("unparseable spool chunk already quarantined by another destination, not retried",
			zap.String("filename", fn),
			zap.String("quarantine", dst),
			zap.Int("attempts", attempts),
			zap.Error(cause),
		)
		return true
	}

	logger.Error("unparseable spool chunk quarantined, not retried",
		zap.String("filename", fn),
		zap.String("quarantine", dst),
		zap.Int("attempts", attempts),
		zap.Error(cause),
	)

	return true
}

// quarantineChunk moves the spool chunk behind the queue entry fn into the
// quarantine directory of the spool root and removes the entry, so no scanner
// retries the chunk. It returns the path the chunk was moved to and whether
// the chunk was already gone (another destination of the same spool
// quarantined it first).
//
// The queue entry is a symlink to the chunk in the spool root, so the chunk
// itself has to leave the root: a marker next to the symlink would not help,
// because the spool sweep re-creates missing links of every chunk it finds in
// the root. A chunk another uploader quarantined first is not an error.
func (u *Base) quarantineChunk(fn string) (string, bool, error) {
	chunk := fn
	if target, err := os.Readlink(fn); err == nil {
		if !filepath.IsAbs(target) {
			target = filepath.Join(filepath.Dir(fn), target)
		}
		chunk = target
	}

	dir := filepath.Join(filepath.Dir(chunk), quarantineDir)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return "", false, err
	}

	dst := filepath.Join(dir, filepath.Base(chunk))
	if err := os.Rename(chunk, dst); err != nil {
		if !errors.Is(err, fs.ErrNotExist) {
			return "", false, err
		}
		// another destination moved it first; this entry still has to go
		alreadyGone := true
		if err := os.Remove(fn); err != nil && !errors.Is(err, fs.ErrNotExist) {
			u.logger.Warn("remove quarantined chunk link failed",
				zap.String("filename", fn),
				zap.Error(err),
			)
		}
		return dst, alreadyGone, nil
	}

	if err := os.Remove(fn); err != nil && !errors.Is(err, fs.ErrNotExist) {
		// the chunk is out of the spool: the remaining link only dangles and
		// the sweep of the other tables removes it
		u.logger.Warn("remove quarantined chunk link failed",
			zap.String("filename", fn),
			zap.Error(err),
		)
	}

	return dst, false, nil
}
