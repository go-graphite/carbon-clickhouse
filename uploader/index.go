package uploader

import (
	"bytes"
	"io"
	"sync"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/msaf1980/go-stringutils"
	"go.uber.org/zap"
)

type Index struct {
	*cached
}

var _ Uploader = &Index{}
var _ UploaderWithReset = &Index{}

const ReverseLevelOffset = 10000
const TreeLevelOffset = 20000
const ReverseTreeLevelOffset = 30000

const DefaultTreeDate = 42 // 1970-02-12

func NewIndex(base *Base) *Index {
	u := &Index{}
	u.cached = newCached(base)
	u.cached.parser = u.parseFile
	return u
}

func (u *Index) parseName(name, reverseName []byte, treeDate, days uint16, version uint32, disableDailyIndex bool, indexBuf *indexBuffers) error {
	var index, l int
	var p []byte

	sizeIndex := 2 * (RowBinary.SIZE_INT16 /* days */ +
		RowBinary.SIZE_INT32 + len(name) +
		RowBinary.SIZE_INT32) //  version

	if sizeIndex >= indexBuf.wb.FreeSize() {
		return errBufOverflow
	}
	indexBuf.wb.Reset()

	level := pathLevel(name)

	// Tree
	indexBuf.wb.WriteUint16(treeDate)
	indexBuf.wb.WriteUint32(uint32(level + TreeLevelOffset))
	indexBuf.wb.WriteBytes(name)
	indexBuf.wb.WriteUint32(version)

	p = name
	l = level
	for l--; l > 0; l-- {
		index = bytes.LastIndexByte(p, '.')
		segment := p[:index+1]
		if indexBuf.newUniq[unsafeString(segment)] {
			break
		}

		sizeIndex += RowBinary.SIZE_INT16 /* days */ +
			RowBinary.SIZE_INT32 + len(segment) +
			RowBinary.SIZE_INT32 //  version

		if sizeIndex >= indexBuf.wb.FreeSize() {
			return errBufOverflow
		}

		indexBuf.newUniq[string(p[:index+1])] = true

		indexBuf.wb.WriteUint16(treeDate)
		indexBuf.wb.WriteUint32(uint32(l + TreeLevelOffset))
		indexBuf.wb.WriteBytes(p[:index+1])
		indexBuf.wb.WriteUint32(version)

		p = p[:index]
	}

	// Write data with treeDate
	indexBuf.wb.WriteUint16(treeDate)
	indexBuf.wb.WriteUint32(uint32(level + ReverseTreeLevelOffset))
	indexBuf.wb.WriteBytes(reverseName)
	indexBuf.wb.WriteUint32(version)

	// Skip daily index
	if !disableDailyIndex {
		// Direct path with date
		indexBuf.wb.WriteUint16(days)
		indexBuf.wb.WriteUint32(uint32(level))
		indexBuf.wb.WriteBytes(name)
		indexBuf.wb.WriteUint32(version)

		// Reverse path with date
		indexBuf.wb.WriteUint16(days)
		indexBuf.wb.WriteUint32(uint32(level + ReverseLevelOffset))
		indexBuf.wb.WriteBytes(reverseName)
		indexBuf.wb.WriteUint32(version)
	}

	return nil
}

type indexBuffers struct {
	wb          RowBinary.WriteBuffer
	newUniq     map[string]bool
	reverseName []byte
	key         stringutils.Builder
}

var indexBufferPool = sync.Pool{
	New: func() interface{} {
		b := &indexBuffers{
			wb:          RowBinary.WriteBuffer{},
			newUniq:     make(map[string]bool),
			reverseName: make([]byte, 256),
		}
		b.key.Grow(128)
		return b
	},
}

func getIndexBuffer() *indexBuffers {
	b := indexBufferPool.Get().(*indexBuffers)
	b.wb.Reset()
	for k := range b.newUniq {
		delete(b.newUniq, k)
	}

	return b
}

func releaseIndexBuffer(b *indexBuffers) {
	indexBufferPool.Put(b)
}

// parseFile writes the index records of one spool file to out. newSeries is
// the batch-wide set of series this attempt has emitted; series it skips
// keep the INSERT free of duplicates across the batch's files.
func (u *Index) parseFile(filename string, out io.Writer, newSeries map[string]bool) (uint64, error) {
	var reader *RowBinary.Reader
	var err error
	var n uint64

	reader, err = RowBinary.NewReader(filename, false)
	if err != nil {
		return n, err
	}
	defer reader.Close()

	version := uint32(time.Now().Unix())
	indexBuf := getIndexBuffer()
	defer releaseIndexBuffer(indexBuf)

	treeDate := uint16(DefaultTreeDate)
	if !u.config.TreeDate.IsZero() {
		treeDate = RowBinary.TimestampToDays(uint32(u.config.TreeDate.Unix()))
	}

	hashFunc := u.config.hashFunc
	if hashFunc == nil {
		hashFunc = keepOriginal
	}

	// Pre-write the next day's rows during the window before the day
	// boundary, only when the daily index is enabled (upstream #130).
	prewrite := !u.config.DisableDailyIndex && u.config.DailyPrewrite.Value() > 0

	// emit writes the rows of one cache key (tree + daily rows, tree only
	// when the daily index is disabled), unless the series is already known
	// for this key. Runs for the point's own day AND, when due, for the
	// pre-written next day: even when the own-day key is already cached,
	// because exactly that series is the one that has tomorrow pre-written.
	emit := func(key, nameStr string, name, reverseName []byte, days uint16) error {
		if u.existsCache.Exists(key) {
			return nil
		}
		if newSeries[key] {
			return nil
		}
		newSeries[stringutils.Clone(key)] = true
		n++
		if err := u.parseName(name, reverseName, treeDate, days, version, u.config.DisableDailyIndex, indexBuf); err != nil {
			u.logger.Warn("parse",
				zap.String("metric", nameStr), zap.String("type", "index"), zap.String("name", filename), zap.Error(err),
			)
			return nil
		}
		if _, err := out.Write(indexBuf.wb.Bytes()); err != nil {
			return err
		}
		return nil
	}

	for {
		name, err := reader.ReadRecord()
		if err != nil { // io.EOF or corrupted file
			break
		}

		// skip tagged
		if bytes.IndexByte(name, '?') >= 0 {
			continue
		}

		nameStr := unsafeString(name)
		// With the daily index disabled all rows get the fixed treeDate, so
		// key with it instead of the point's day: the key then no longer
		// changes at midnight and each series' tree rows are not rewritten
		// at the day change. (upstream #130)
		days := reader.Days()
		keyDate := uint64(days)
		if u.config.DisableDailyIndex {
			keyDate = uint64(treeDate)
		}
		indexBuf.key.Reset()
		indexBuf.key.WriteUint(keyDate, 10)
		indexBuf.key.WriteByte(':')
		indexBuf.key.WriteString(hashFunc(nameStr))
		key := indexBuf.key.String()

		// the reverse name is shared by today's and the pre-written rows
		l := len(name)
		if l > len(indexBuf.reverseName) {
			indexBuf.reverseName = make([]byte, len(name)*2)
		}
		reverseName := indexBuf.reverseName[:len(name)]
		RowBinary.ReverseBytesTo(reverseName, name)

		// the point's own day
		if err := emit(key, nameStr, name, reverseName, days); err != nil {
			return n, err
		}

		// pre-write tomorrow's rows near the day boundary; the new day's
		// keys are then cached at midnight, so only series not seen in the
		// window are written then
		if prewrite {
			ts := reader.Timestamp()
			if prewriteDue(nameStr, ts, days, u.config.DailyPrewrite.Value(), u.now()) {
				indexBuf.key.Reset()
				indexBuf.key.WriteUint(uint64(days)+1, 10)
				indexBuf.key.WriteByte(':')
				indexBuf.key.WriteString(hashFunc(nameStr))
				if err := emit(indexBuf.key.String(), nameStr, name, reverseName, days+1); err != nil {
					return n, err
				}
			}
		}
	}

	return n, nil
}
