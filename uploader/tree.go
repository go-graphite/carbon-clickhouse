package uploader

import (
	"bytes"
	"encoding/binary"
	"fmt"
	"io"
	"sync/atomic"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"go.uber.org/zap"
)

const (
	// maxTreeRecordBytes bounds the expanded output of one spool record: its
	// own row plus every ancestor row it emits. A crafted deep name would
	// otherwise expand to O(name^2) bytes in the INSERT.
	maxTreeRecordBytes = 4 << 20
	// maxTreeAncestors bounds the total rows one record may emit (its own row
	// plus its ancestors), so a name may add at most maxTreeAncestors-1
	// ancestor rows. The row count, not the byte count, is what catches deep
	// names of tiny segments.
	maxTreeAncestors = 1024
)

type Tree struct {
	*cached
	skipped uint32 // atomic: records skipped by the per-record output budget
}

var _ Uploader = &Tree{}
var _ UploaderWithReset = &Tree{}

func NewTree(base *Base) *Tree {
	u := &Tree{}
	u.cached = newCached(base)
	u.cached.parser = u.parseFile
	if u.config.TreeDate.IsZero() {
		u.query = fmt.Sprintf("%s (Level, Path, Version)", u.config.TableName)
	} else {
		u.query = fmt.Sprintf("%s (Date, Level, Path, Version)", u.config.TableName)
	}
	return u
}

// Stat reports the cached uploader metrics plus the records skipped by the
// per-record output budget since the last call.
func (u *Tree) Stat(send func(metric string, value float64)) {
	u.cached.Stat(send)
	send("skipped", float64(atomic.SwapUint32(&u.skipped, 0)))
}

// parseFile writes the tree records of one spool file to out and returns the
// series it emitted: series the loop skips keep the INSERT free of
// duplicates within the file.
func (u *Tree) parseFile(filename string, out io.Writer) (uint64, map[string]bool, error) {
	var n uint64

	reader, err := RowBinary.NewReader(filename, false)
	if err != nil {
		return n, nil, err
	}
	defer reader.Close()

	version := uint32(time.Now().Unix())

	var days uint16
	if !u.config.TreeDate.IsZero() {
		days = RowBinary.TimestampToDays(uint32(u.config.TreeDate.Unix()))
	}

	newSeries := make(map[string]bool)

	var level, index, l int
	var p []byte

	writePathLevel := func(p []byte, level int) error {
		if days > 0 {
			if err := RowBinary.WriteUint16(out, days); err != nil {
				return err
			}
		}
		if err := RowBinary.WriteUint32(out, uint32(level)); err != nil {
			return err
		}
		if err := RowBinary.WriteBytes(out, p); err != nil {
			return err
		}
		if err := RowBinary.WriteUint32(out, version); err != nil {
			return err
		}
		return nil
	}

	// uvarintLen is the length binary.PutUvarint encodes v to, as WriteBytes
	// prefixes a path with it.
	uvarintLen := func(v uint64) int {
		var buf [binary.MaxVarintLen64]byte
		return binary.PutUvarint(buf[:], v)
	}

	// rowSize is the output length of one path's row: the level and version
	// columns, the path with its uvarint length, and the date column when the
	// tree date is configured.
	headerSize := 2 * RowBinary.SIZE_INT32
	if days > 0 {
		headerSize += RowBinary.SIZE_INT16
	}
	rowSize := func(p []byte) int {
		return headerSize + uvarintLen(uint64(len(p))) + len(p)
	}

	// recordCost is the rows and bytes one record adds to out: its own row
	// plus one row per ancestor prefix it would emit. It walks exactly the
	// prefixes of the emit loop below, stopping at the first ancestor already
	// in newSeries, but without touching newSeries: a record rejected here
	// leaves no trace, so the series is not marked as existing.
	recordCost := func(name []byte, level int) (rows, size int) {
		rows, size = 1, rowSize(name)
		p, l := name, level
		for l--; l > 0; l-- {
			dot := bytes.LastIndexByte(p, '.')
			if newSeries[unsafeString(p[:dot+1])] {
				break
			}
			rows++
			size += rowSize(p[:dot+1])
			p = p[:dot]
		}
		return rows, size
	}

LineLoop:
	for {
		name, err := reader.ReadRecord()
		if err != nil { // io.EOF or corrupted file
			break
		}

		// skip tagged
		if bytes.IndexByte(name, '?') >= 0 {
			continue
		}

		if u.existsCache.Exists(unsafeString(name)) {
			continue LineLoop
		}

		if newSeries[unsafeString(name)] {
			continue LineLoop
		}

		level = pathLevel(name)

		// one crafted name must not expand to O(name^2) rows in the INSERT
		if rows, size := recordCost(name, level); size > maxTreeRecordBytes || rows > maxTreeAncestors {
			// bounded for the log: a metric name can be arbitrarily long
			logName := name
			if len(logName) > 64 {
				logName = logName[:64]
			}
			u.logger.Warn("parse",
				zap.String("metric", unsafeString(logName)), zap.String("type", "tree"), zap.String("name", filename),
				zap.Int("records", rows), zap.Int("bytes", size),
			)
			atomic.AddUint32(&u.skipped, 1)
			continue LineLoop
		}
		n++

		newSeries[string(name)] = true

		if err = writePathLevel(name, level); err != nil {
			return n, nil, err
		}

		p = name
		l = level
		for l--; l > 0; l-- {
			index = bytes.LastIndexByte(p, '.')
			if newSeries[unsafeString(p[:index+1])] {
				break
			}

			newSeries[string(p[:index+1])] = true

			if err = writePathLevel(p[:index+1], l); err != nil {
				return n, nil, err
			}

			p = p[:index]
		}
	}

	return n, newSeries, nil
}
