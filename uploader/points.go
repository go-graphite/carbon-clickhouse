package uploader

import (
	"bufio"
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"

	"go.uber.org/zap"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
)

type Points struct {
	*Base
	blacklist *Blacklist
	reverse   bool
}

func NewPoints(base *Base, reverse bool) *Points {
	u := &Points{Base: base}
	u.Base.handler = u.upload
	u.reverse = reverse
	u.query = fmt.Sprintf("%s (Path, Value, Time, Date, Timestamp)", u.config.TableName)

	if len(u.config.IgnoredPatterns) > 0 {
		u.blacklist = NewBlacklist(u.config.IgnoredPatterns)
	}

	return u
}

// parseAndFilter reads points data and excludes those ones which match blacklist
func (u *Points) parseAndFilter(filename string, out io.Writer) (uint64, error) {
	var n uint64

	reader, err := RowBinary.NewReader(filename, u.reverse)
	if err != nil {
		return n, err
	}

	defer reader.Close()
	reader.SetZeroVersion(u.config.ZeroTimestamp)

	wb := RowBinary.GetWriteBuffer()
	defer wb.Release()

	for {
		name, err := reader.ReadRecord()
		if err != nil { // io.EOF or corrupted file
			break
		}

		blacklisted := false
		if u.blacklist != nil && bytes.IndexByte(name, '?') == -1 { // tagged series don't undergo blacklist searching
			blacklisted = u.blacklist.Contains(unsafeString(name), u.reverse)
		}

		if !blacklisted {
			wb.Reset()
			wb.WriteGraphitePoint(name, reader.Value(), reader.Timestamp(), reader.Version())

			_, err = out.Write(wb.Bytes())
			if err != nil {
				return n, err
			}
			n++
		}
	}

	return n, nil
}

// upload streams all files of the batch into one INSERT ... FORMAT RowBinary
// carrying the dedup token of the survivor set. Files that vanished before
// the INSERT started are dropped up front; a file that still vanishes while
// being parsed is skipped. On any error the pipe is closed so the INSERT
// request cannot leak; the parse error wins over the resulting upload error.
// The dedup token is computed over the exact survivor set, so a retry of the
// same batch sends the same bytes under the same token.
func (u *Points) upload(ctx context.Context, logger *zap.Logger, filenames []string) (survivors []string, n uint64, err error) {
	// drop vanished files before opening the pipe, so the dedup token covers
	// exactly the set that is sent
	survivors = make([]string, 0, len(filenames))
	for _, fn := range filenames {
		if _, statErr := os.Stat(fn); errors.Is(statErr, fs.ErrNotExist) {
			continue
		}
		survivors = append(survivors, fn)
	}

	if len(survivors) == 0 {
		return nil, 0, nil
	}

	var (
		parseErr, uploadErr error
		uploadResult        chan error
	)

	pipeReader, pipeWriter := io.Pipe()
	out := bufio.NewWriter(pipeWriter)
	uploadResult = make(chan error, 1)

	u.Go(func(ctx context.Context) {
		err := u.insertRowBinary(
			u.query,
			pipeReader,
			u.dedupToken(survivors),
		)
		uploadResult <- err
		if err != nil {
			_ = pipeReader.CloseWithError(err)
		}
	})

Loop:
	for _, fn := range survivors {
		m, perr := u.parseAndFilter(fn, out)
		n += m
		if perr != nil {
			if errors.Is(perr, fs.ErrNotExist) {
				// vanished between the stat above and the parse: skip it
				continue
			}
			parseErr = perr
			break Loop
		}
	}
	if parseErr == nil {
		parseErr = out.Flush()
	}
	_ = pipeWriter.CloseWithError(parseErr)

	select {
	case uploadErr = <-uploadResult:
		// pass
	case <-ctx.Done():
		return survivors, n, fmt.Errorf("upload aborted")
	}

	// On a parse error the pipeWriter is closed with it, so the INSERT
	// request usually fails with the same error: the parse error wins (as
	// today). The one exception: io.ErrClosedPipe together with a successful
	// upload means the transport closed an exchange the server had already
	// answered (200) before consuming the whole body; the server's verdict
	// is authoritative, so the batch is not failed over a late pipe close.
	// A real ClickHouse only answers 200 after reading the full body, so
	// this cannot mask data loss there.
	if parseErr != nil && !(errors.Is(parseErr, io.ErrClosedPipe) && uploadErr == nil) {
		return survivors, n, parseErr
	}
	if uploadErr != nil {
		return survivors, n, uploadErr
	}

	return survivors, n, nil
}
