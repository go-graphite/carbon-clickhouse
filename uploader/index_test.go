package uploader

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/RowBinary/reader"
	"github.com/lomik/carbon-clickhouse/helper/config"
	"github.com/lomik/carbon-clickhouse/helper/tests"
	"github.com/lomik/zapwriter"
	"github.com/stretchr/testify/assert"
)

type indexRecord struct {
	date    uint16
	level   uint32
	name    string
	version uint32
}

func (r *indexRecord) Read(rdr *reader.Reader) error {
	var err error
	r.date, err = rdr.ReadUint16()
	if err != nil {
		return err
	}
	r.level, err = rdr.ReadUint32()
	if err != nil {
		return reader.CheckError(err)
	}
	r.name, err = rdr.ReadString()
	if err != nil {
		return reader.CheckError(err)
	}
	r.version, err = rdr.ReadUint32()

	return reader.CheckError(err)
}

func verifyIndexRecord(want, got *indexRecord, start, end uint32) (errs []string) {
	if want.date != got.date {
		errs = append(errs, fmt.Sprintf("date want %d, got %d", want.date, got.date))
	}
	if want.level != got.level {
		errs = append(errs, fmt.Sprintf("level want %d, got %d", want.level, got.level))
	}
	if want.name != got.name {
		errs = append(errs, fmt.Sprintf("name want %q, got %q", want.name, got.name))
	}
	if got.version < start || got.version > end {
		errs = append(errs, fmt.Sprintf("version want beetween %d and %d, got %d", start, end, got.version))
	}
	return
}

func TestIndexParseFileDedup(t *testing.T) {
	points := []point{
		{
			path:    "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			value:   1.0,
			time:    1559465760,
			date:    18049,
			version: 1559465760,
		},
		{
			// duplicate for index
			path:    "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			value:   2.0,
			time:    1559465800,
			date:    18049,
			version: 1559465800,
		},
		{
			// duplicate parts for index
			path:    "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			value:   2.0,
			time:    1559465800,
			date:    18049,
			version: 1559465800,
		},
		{
			// next day
			path:    "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			value:   1.0,
			time:    1662098177,
			date:    19237,
			version: 1662098177,
		},
		{
			// tagged metric
			path:    "errors?app=carbon-clickhouse&scope=tcp",
			value:   1.0,
			time:    1662098177,
			date:    19237,
			version: 1662098177,
		},
	}

	wantIndexRecords := []indexRecord{
		// carbon.agents.carbon-clickhouse.writer.writtenBytes
		{date: 42, level: TreeLevelOffset + 5, name: "carbon.agents.carbon-clickhouse.writer.writtenBytes"},
		{date: 42, level: TreeLevelOffset + 4, name: "carbon.agents.carbon-clickhouse.writer."},
		{date: 42, level: TreeLevelOffset + 3, name: "carbon.agents.carbon-clickhouse."},
		{date: 42, level: TreeLevelOffset + 2, name: "carbon.agents."},
		{date: 42, level: TreeLevelOffset + 1, name: "carbon."},
		{date: 42, level: ReverseTreeLevelOffset + 5, name: "writtenBytes.writer.carbon-clickhouse.agents.carbon"},
		{date: 18049, level: 5, name: "carbon.agents.carbon-clickhouse.writer.writtenBytes"},
		{date: 18049, level: ReverseLevelOffset + 5, name: "writtenBytes.writer.carbon-clickhouse.agents.carbon"},
		// carbon.agents.carbon-clickhouse.tcp.errors
		{date: 42, level: TreeLevelOffset + 6, name: "carbon.agents.carbon-clickhouse.tcp.receiver.errors"},
		{date: 42, level: TreeLevelOffset + 5, name: "carbon.agents.carbon-clickhouse.tcp.receiver."},
		{date: 42, level: TreeLevelOffset + 4, name: "carbon.agents.carbon-clickhouse.tcp."},
		{date: 42, level: ReverseTreeLevelOffset + 6, name: "errors.receiver.tcp.carbon-clickhouse.agents.carbon"},
		{date: 18049, level: 6, name: "carbon.agents.carbon-clickhouse.tcp.receiver.errors"},
		{date: 18049, level: ReverseLevelOffset + 6, name: "errors.receiver.tcp.carbon-clickhouse.agents.carbon"},
		// next day
		// TODO (msaf1980): maybe can deduplicated, but not at now
		{date: 42, level: TreeLevelOffset + 6, name: "carbon.agents.carbon-clickhouse.tcp.receiver.errors"},
		{date: 42, level: ReverseTreeLevelOffset + 6, name: "errors.receiver.tcp.carbon-clickhouse.agents.carbon"},
		// next day - continue
		{date: 19237, level: 6, name: "carbon.agents.carbon-clickhouse.tcp.receiver.errors"},
		{date: 19237, level: ReverseLevelOffset + 6, name: "errors.receiver.tcp.carbon-clickhouse.agents.carbon"},
	}
	cacheMap := map[string]bool{
		"18049:carbon.agents.carbon-clickhouse.tcp.receiver.errors": true,
		"18049:carbon.agents.carbon-clickhouse.writer.writtenBytes": true,
		"19237:carbon.agents.carbon-clickhouse.tcp.receiver.errors": true,
	}

	filename, err := writeFile(points, config.CompAlgoNone, 0)
	if err != nil {
		t.Fatalf("writeFile() got error: %v", err)
	}
	defer os.Remove(filename)

	logger := zapwriter.Logger("upload")
	base := &Base{
		queue:   make(chan string, 1024),
		inQueue: make(map[string]bool),
		logger:  logger,
		config:  &Config{TableName: "test", DisableDailyIndex: false},
	}
	u := NewIndex(base)

	for i := 0; i < 3; i++ {
		t.Run("#"+strconv.Itoa(i), func(t *testing.T) {
			var out bytes.Buffer
			start := uint32(time.Now().Unix())
			n, m, err := u.parseFile(filename, &out)
			end := uint32(time.Now().Unix())
			if err != nil {
				t.Fatalf("Index.parseFile() got error: %v", err)
			}
			if n != 3 {
				t.Errorf("Index.parseFile() got %d, want %d", n, 3)
			}

			records := make([]indexRecord, 0, len(wantIndexRecords))
			var rec indexRecord
			br := reader.NewReader(&out)
			for err = rec.Read(br); err == nil; err = rec.Read(br) {
				records = append(records, rec)
			}
			if err != io.EOF {
				t.Fatalf("indexRecord.Read() got error: %v", err)
			}
			maxLen := tests.Max(len(wantIndexRecords), len(records))
			for i := 0; i < maxLen; i++ {
				if i >= len(records) {
					t.Errorf("[%d]\n- %+v", i, wantIndexRecords[i])
				} else if i >= len(wantIndexRecords) {
					t.Errorf("[%d]\n+ %+v", i, records[i])
				} else if errs := verifyIndexRecord(&wantIndexRecords[i], &records[i], start, end); len(errs) > 0 {
					t.Errorf("[%d] %+v\n%s", i, records[i], strings.Join(errs, "\n"))
				}
			}

			for v := range cacheMap {
				if _, exist := m[v]; !exist {
					t.Errorf("Index.parseFile() got\n- map[%s]", v)
				}
			}
			for v := range m {
				if _, exist := cacheMap[v]; !exist {
					t.Errorf("Index.parseFile() got\n+ map[%s]", v)
				}
			}
		})
	}
}

func TestIndexParseFileDedupNoDaily(t *testing.T) {
	points := []point{
		{
			path:    "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			value:   1.0,
			time:    1559465760,
			date:    18049,
			version: 1559465760,
		},
		{
			// duplicate for index
			path:    "carbon.agents.carbon-clickhouse.writer.writtenBytes",
			value:   2.0,
			time:    1559465800,
			date:    18049,
			version: 1559465800,
		},
		{
			// duplicate parts for index
			path:    "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			value:   2.0,
			time:    1559465800,
			date:    18049,
			version: 1559465800,
		},
		{
			// next day
			path:    "carbon.agents.carbon-clickhouse.tcp.receiver.errors",
			value:   1.0,
			time:    1662098177,
			date:    19237,
			version: 1662098177,
		},
		{
			// tagged metric
			path:    "errors?app=carbon-clickhouse&scope=tcp",
			value:   1.0,
			time:    1662098177,
			date:    19237,
			version: 1662098177,
		},
	}

	wantIndexRecords := []indexRecord{
		// carbon.agents.carbon-clickhouse.writer.writtenBytes
		{date: 42, level: TreeLevelOffset + 5, name: "carbon.agents.carbon-clickhouse.writer.writtenBytes"},
		{date: 42, level: TreeLevelOffset + 4, name: "carbon.agents.carbon-clickhouse.writer."},
		{date: 42, level: TreeLevelOffset + 3, name: "carbon.agents.carbon-clickhouse."},
		{date: 42, level: TreeLevelOffset + 2, name: "carbon.agents."},
		{date: 42, level: TreeLevelOffset + 1, name: "carbon."},
		{date: 42, level: ReverseTreeLevelOffset + 5, name: "writtenBytes.writer.carbon-clickhouse.agents.carbon"},
		{date: 42, level: TreeLevelOffset + 6, name: "carbon.agents.carbon-clickhouse.tcp.receiver.errors"},
		{date: 42, level: TreeLevelOffset + 5, name: "carbon.agents.carbon-clickhouse.tcp.receiver."},
		{date: 42, level: TreeLevelOffset + 4, name: "carbon.agents.carbon-clickhouse.tcp."},
		{date: 42, level: ReverseTreeLevelOffset + 6, name: "errors.receiver.tcp.carbon-clickhouse.agents.carbon"},
		// next day
		// TODO (msaf1980): maybe can deduplicated, but not at now
		{date: 42, level: TreeLevelOffset + 6, name: "carbon.agents.carbon-clickhouse.tcp.receiver.errors"},
		{date: 42, level: ReverseTreeLevelOffset + 6, name: "errors.receiver.tcp.carbon-clickhouse.agents.carbon"},
	}
	// @TODO(msaf1980): may be 42 as date prefix ?
	cacheMap := map[string]bool{
		"18049:carbon.agents.carbon-clickhouse.tcp.receiver.errors": true,
		"18049:carbon.agents.carbon-clickhouse.writer.writtenBytes": true,
		"19237:carbon.agents.carbon-clickhouse.tcp.receiver.errors": true,
	}

	filename, err := writeFile(points, config.CompAlgoNone, 0)
	if err != nil {
		t.Fatalf("writeFile() got error: %v", err)
	}
	defer os.Remove(filename)

	logger := zapwriter.Logger("upload")
	base := &Base{
		queue:   make(chan string, 1024),
		inQueue: make(map[string]bool),
		logger:  logger,
		config:  &Config{TableName: "test", DisableDailyIndex: true},
	}
	u := NewIndex(base)

	for i := 0; i < 3; i++ {
		t.Run("#"+strconv.Itoa(i), func(t *testing.T) {
			var out bytes.Buffer
			start := uint32(time.Now().Unix())
			n, m, err := u.parseFile(filename, &out)
			end := uint32(time.Now().Unix())
			if err != nil {
				t.Fatalf("Index.parseFile() got error: %v", err)
			}
			if n != 3 {
				t.Errorf("Index.parseFile() got %d, want %d", n, 3)
			}

			records := make([]indexRecord, 0, len(wantIndexRecords))
			var rec indexRecord
			br := reader.NewReader(&out)
			for err = rec.Read(br); err != io.EOF; err = rec.Read(br) {
				records = append(records, rec)
			}
			maxLen := tests.Max(len(wantIndexRecords), len(records))
			for i := 0; i < maxLen; i++ {
				if i >= len(records) {
					t.Errorf("[%d]\n- %+v", i, wantIndexRecords[i])
				} else if i >= len(wantIndexRecords) {
					t.Errorf("[%d]\n+ %+v", i, records[i])
				} else if errs := verifyIndexRecord(&wantIndexRecords[i], &records[i], start, end); len(errs) > 0 {
					t.Errorf("[%d] %+v\n%s", i, records[i], strings.Join(errs, "\n"))
				}
			}

			for v := range cacheMap {
				if _, exist := m[v]; !exist {
					t.Errorf("Index.parseFile() got\n- map[%s]", v)
				}
			}
			for v := range m {
				if _, exist := cacheMap[v]; !exist {
					t.Errorf("Index.parseFile() got\n+ map[%s]", v)
				}
			}
		})
	}
}

func verifyIndexUploaded(t *testing.T, b io.Reader, points []point, start, end uint32, disableDailyIndex bool) {
	var (
		rec indexRecord
		err error
	)

	br := reader.NewReader(b)
	newUniq := make(map[string]bool)

	for i, point := range points {
		if strings.IndexByte(point.path, '?') >= 0 {
			continue
		}

		bpath := []byte(point.path)
		level := pathLevel(bpath)

		// Tree
		if err = rec.Read(br); err != nil {
			t.Fatalf("read [%d] tree[%d]: %v,\nwant\n%+v", i, level+TreeLevelOffset, err, point)
		}

		wantRecord := indexRecord{
			date:  DefaultTreeDate,
			level: uint32(TreeLevelOffset + level),
			name:  point.path,
		}

		if errs := verifyIndexRecord(&wantRecord, &rec, start, end); len(errs) > 0 {
			t.Fatalf("verify [%d] tree[%d]: +%v\n%s", i, level+TreeLevelOffset, rec, strings.Join(errs, "\n"))
		}
		p := bpath
		for l := level - 1; l > 0; l-- {
			dot := bytes.LastIndexByte(p, '.')
			s := unsafeString(p[:dot+1])
			if newUniq[s] {
				break
			}
			newUniq[string(s)] = true

			if err = rec.Read(br); err != nil {
				t.Fatalf("read [%d] tree[%d]: %v,\nwant\n%+v", i, l+TreeLevelOffset, err, point)
			}
			wantRecord := indexRecord{
				date:  DefaultTreeDate,
				level: uint32(l + TreeLevelOffset),
				name:  s,
			}
			if errs := verifyIndexRecord(&wantRecord, &rec, start, end); len(errs) > 0 {
				t.Fatalf("verify [%d] tree[%d]: +%v\n%s", i, i+TreeLevelOffset, rec, strings.Join(errs, "\n"))
			}
			p = p[:dot]
		}

		// Reverse path without date
		if err = rec.Read(br); err != nil {
			t.Fatalf("read [%d] tree_reverse[%d]: %v,\nwant\n%+v", i, level+ReverseTreeLevelOffset, err, point)
		}

		rpath := RowBinary.ReverseBytes(bpath)

		wantRecord = indexRecord{
			date:  DefaultTreeDate,
			level: uint32(level + ReverseTreeLevelOffset),
			name:  string(rpath),
		}
		if errs := verifyIndexRecord(&wantRecord, &rec, start, end); len(errs) > 0 {
			t.Fatalf("verify [%d] tree_reverse[%d]: +%v\n%s", i, level+ReverseTreeLevelOffset, rec, strings.Join(errs, "\n"))
		}

		if disableDailyIndex {
			continue
		}

		// Direct path with date
		if err = rec.Read(br); err != nil {
			t.Fatalf("read [%d] daily[%d]: %v,\nwant\n%+v", i, level, err, point)
		}
		wantRecord = indexRecord{
			date:  point.date,
			level: uint32(level),
			name:  point.path,
		}
		if errs := verifyIndexRecord(&wantRecord, &rec, start, end); len(errs) > 0 {
			t.Fatalf("verify [%d] daily[%d]: +%v\n%s", i, level, rec, strings.Join(errs, "\n"))
		}

		// Reverse path with date
		if err = rec.Read(br); err != nil {
			t.Fatalf("read [%d] daily_reverse[%d]: %v,\nwant\n%+v", i, level+ReverseLevelOffset, err, point)
		}
		wantRecord = indexRecord{
			date:  point.date,
			level: uint32(level + ReverseLevelOffset),
			name:  unsafeString(rpath),
		}
		if errs := verifyIndexRecord(&wantRecord, &rec, start, end); len(errs) > 0 {
			t.Fatalf("verify [%d] daily_reverse[%d]: +%v\n%s", i, level+ReverseLevelOffset, rec, strings.Join(errs, "\n"))
		}
	}

	if err = rec.Read(br); err == nil {
		t.Fatalf("read at end: got '%+v', want '%v'", rec, io.EOF)
	} else if err != io.EOF {
		t.Fatalf("read at end: got '%v', want '%v'", err, io.EOF)
	}
}

func TestIndexParseFile(t *testing.T) {
	points := generateMetrics()
	wantPoints := uint64(len(points) / 2)
	cacheMap := buildCacheMap(points, false)

	tests := []struct {
		name              string
		compress          config.CompAlgo
		compressLevel     int
		disableDailyIndex bool
	}{
		{
			name:          "Uncompressed",
			compress:      config.CompAlgoNone,
			compressLevel: 0,
		},
		{
			name:              "Uncompressed without daily index",
			compress:          config.CompAlgoNone,
			compressLevel:     0,
			disableDailyIndex: true,
		},
		{
			name:          "Compressed",
			compress:      config.CompAlgoNone,
			compressLevel: 3,
		},
		{
			name:              "Compressed without daily index",
			compress:          config.CompAlgoNone,
			compressLevel:     3,
			disableDailyIndex: true,
		},
	}
	logger := zapwriter.Logger("upload")
	for _, tt := range tests {
		filename, err := writeFile(points, tt.compress, tt.compressLevel)
		if err != nil {
			t.Fatalf("writeFile() got error: %v", err)
		}
		defer os.Remove(filename)

		base := &Base{
			queue:   make(chan string, 1024),
			inQueue: make(map[string]bool),
			logger:  logger,
			config:  &Config{TableName: "test", DisableDailyIndex: tt.disableDailyIndex},
		}
		u := NewIndex(base)

		for i := 0; i < 3; i++ {
			t.Run("#"+strconv.Itoa(i), func(t *testing.T) {
				var out bytes.Buffer
				start := uint32(time.Now().Unix())
				n, m, err := u.parseFile(filename, &out)
				end := uint32(time.Now().Unix())
				if err != nil {
					t.Fatalf("Index.parseFile() got error: %v", err)
				}
				if n != wantPoints {
					t.Errorf("Index.parseFile() got %d, want %d", n, wantPoints)
				}
				for v := range cacheMap {
					if _, exist := m[v]; !exist {
						t.Errorf("Index.parseFile() got\n- map[%s]", v)
					}
				}
				for v := range m {
					if _, exist := cacheMap[v]; !exist {
						t.Errorf("Index.parseFile() got\n+ map[%s]", v)
					}
				}

				verifyIndexUploaded(t, &out, points, start, end, tt.disableDailyIndex)
			})
		}
	}
}

type indexBench struct {
	name              string
	compress          config.CompAlgo
	compressLevel     int
	disableDailyIndex bool
}

func benchmarkIndexParseFile(b *testing.B, bm *indexBench, points []point, wantPoints uint64) {
	logger := zapwriter.Logger("upload")
	var out bytes.Buffer
	out.Grow(524288)

	filename, err := writeFile(points, bm.compress, bm.compressLevel)
	if err != nil {
		b.Fatalf("writeFile() got error: %v", err)
	}
	defer os.Remove(filename)

	b.Run(bm.name, func(b *testing.B) {
		base := &Base{
			queue:   make(chan string, 1024),
			inQueue: make(map[string]bool),
			logger:  logger,
			config:  &Config{TableName: "test", DisableDailyIndex: bm.disableDailyIndex},
		}
		u := NewIndex(base)
		for i := 0; i < b.N; i++ {
			out.Reset()

			n, _, err := u.parseFile(filename, &out)
			if err != nil {
				b.Fatalf("Index.parseFile() got error: %v", err)
			}
			if n != wantPoints {
				b.Fatalf("Index.parseFile() got %d, want %d", n, wantPoints)
			}
		}
	})
}

func BenchmarkIndexParseFileUncompressed(b *testing.B) {
	points := generateMetricsLarge()
	wantPoints := uint64(len(points) / 2)
	wantPointsStr := strconv.FormatUint(wantPoints, 10)
	bm := indexBench{
		name:          fmt.Sprintf("%40s", "Uncompressed "+wantPointsStr),
		compress:      config.CompAlgoNone,
		compressLevel: 0,
	}

	benchmarkIndexParseFile(b, &bm, points, wantPoints)
}

func BenchmarkIndexParseFileCompressed(b *testing.B) {
	points := generateMetricsLarge()
	wantPoints := uint64(len(points) / 2)
	wantPointsStr := strconv.FormatUint(wantPoints, 10)
	bm := indexBench{
		name:          fmt.Sprintf("%40s", "Compressed "+wantPointsStr),
		compress:      config.CompAlgoNone,
		compressLevel: 1,
	}

	benchmarkIndexParseFile(b, &bm, points, wantPoints)
}

func BenchmarkIndexParseFileUncompressedNoDaily(b *testing.B) {
	points := generateMetricsLarge()
	wantPoints := uint64(len(points) / 2)
	wantPointsStr := strconv.FormatUint(wantPoints, 10)
	bm := indexBench{
		name:              fmt.Sprintf("%40s", "Uncompressed without daily index "+wantPointsStr),
		compress:          config.CompAlgoNone,
		compressLevel:     0,
		disableDailyIndex: true,
	}

	benchmarkIndexParseFile(b, &bm, points, wantPoints)
}

func BenchmarkIndexParseFileCompressedNoDaily(b *testing.B) {
	points := generateMetricsLarge()
	wantPoints := uint64(len(points) / 2)
	wantPointsStr := strconv.FormatUint(wantPoints, 10)
	bm := indexBench{
		name:              fmt.Sprintf("%40s", "Compressed without daily index "+wantPointsStr),
		compress:          config.CompAlgoNone,
		compressLevel:     1,
		disableDailyIndex: true,
	}

	benchmarkIndexParseFile(b, &bm, points, wantPoints)
}

func benchmarkIndexParseFileParallel(b *testing.B, bm *indexBench, points []point, wantPoints uint64) {
	b.Run(bm.name, func(b *testing.B) {
		logger := zapwriter.Logger("upload")
		var out bytes.Buffer
		out.Grow(524288)

		filename, err := writeFile(points, bm.compress, bm.compressLevel)
		if err != nil {
			b.Fatalf("writeFile() got error: %v", err)
		}
		defer os.Remove(filename)

		b.Run(bm.name, func(b *testing.B) {
			base := &Base{
				queue:   make(chan string, 1024),
				inQueue: make(map[string]bool),
				logger:  logger,
				config:  &Config{TableName: "test", DisableDailyIndex: bm.disableDailyIndex},
			}
			u := NewIndex(base)

			for i := 0; i < b.N; i++ {
				out.Reset()

				n, _, err := u.parseFile(filename, &out)
				if err != nil {
					b.Fatalf("Index.parseFile() got error: %v", err)
				}
				if n != wantPoints {
					b.Fatalf("Index.parseFile() got %d, want %d", n, wantPoints)
				}
			}
		})
	})
}

func BenchmarkIndexParseFileUncompressedParallel(b *testing.B) {
	points := generateMetricsLarge()
	wantPoints := uint64(len(points) / 2)
	wantPointsStr := strconv.FormatUint(wantPoints, 10)
	bm := indexBench{
		name:          fmt.Sprintf("%40s", "Uncompressed "+wantPointsStr),
		compress:      config.CompAlgoNone,
		compressLevel: 0,
	}

	benchmarkIndexParseFileParallel(b, &bm, points, wantPoints)
}

func TestIndexParseName_Overflow(t *testing.T) {
	indexBuf := getIndexBuffer()
	defer releaseIndexBuffer(indexBuf)

	logger := zapwriter.Logger("upload")
	base := &Base{
		queue:   make(chan string, 1024),
		inQueue: make(map[string]bool),
		logger:  logger,
		config:  &Config{TableName: "test"},
	}
	var sb bytes.Buffer
	for i := 0; i < 400; i++ {
		if i > 0 {
			sb.WriteString(".")
		}
		sb.WriteString(fmt.Sprintf("very_long%d", i))
	}
	u := NewIndex(base)

	name := sb.Bytes()

	l := len(name)
	if l > len(indexBuf.reverseName) {
		indexBuf.reverseName = make([]byte, len(name)*2)
	}
	RowBinary.ReverseBytesTo(indexBuf.reverseName, name)

	treeDate := uint16(DefaultTreeDate)
	days := uint16(10)
	version := uint32(time.Now().Unix())

	err := u.parseName(name, indexBuf.reverseName, treeDate, days, version, u.config.DisableDailyIndex, indexBuf)
	assert.Equal(t, errBufOverflow, err)
}

// TestIndexParseNameBounds checks the parseName size guard against the rows it
// actually writes: the tree and reverse tree rows, the two daily rows unless the
// daily index is disabled, and one row per ancestor level, each of them behind
// its own varint length prefix. A guard that counted too few copies let a name
// of 131060 to 262133 bytes truncate inside WriteBytes and panic in the
// WriteUint32 that follows, so such a name must be rejected with errBufOverflow
// while a name that fits must still be written in full.
func TestIndexParseNameBounds(t *testing.T) {
	base := &Base{
		queue:   make(chan string, 1024),
		inQueue: make(map[string]bool),
		logger:  zapwriter.Logger("upload"),
		config:  &Config{TableName: "test"},
	}
	u := NewIndex(base)

	treeDate := uint16(DefaultTreeDate)
	days := uint16(10)
	version := uint32(time.Now().Unix())

	// parse runs parseName on a record buffer of its own, reversing the name the
	// way parseFile does.
	parse := func(t *testing.T, name []byte, disableDailyIndex bool) (*indexBuffers, error) {
		t.Helper()

		indexBuf := getIndexBuffer()
		t.Cleanup(func() { releaseIndexBuffer(indexBuf) })

		if len(name) > len(indexBuf.reverseName) {
			indexBuf.reverseName = make([]byte, len(name)*2)
		}
		reverseName := indexBuf.reverseName[:len(name)]
		RowBinary.ReverseBytesTo(reverseName, name)

		return indexBuf, u.parseName(name, reverseName, treeDate, days, version, disableDailyIndex, indexBuf)
	}

	t.Run("writes every row of a valid name", func(t *testing.T) {
		name := "carbon.agents.metric"
		level := pathLevel([]byte(name))
		rpath := string(RowBinary.ReverseBytes([]byte(name)))

		for _, disableDailyIndex := range []bool{false, true} {
			indexBuf, err := parse(t, []byte(name), disableDailyIndex)
			if err != nil {
				t.Fatalf("disableDailyIndex=%v: parseName() got error: %v", disableDailyIndex, err)
			}

			want := []indexRecord{
				{date: treeDate, level: uint32(level + TreeLevelOffset), name: name},
				{date: treeDate, level: uint32(level + TreeLevelOffset - 1), name: "carbon.agents."},
				{date: treeDate, level: uint32(level + TreeLevelOffset - 2), name: "carbon."},
				{date: treeDate, level: uint32(level + ReverseTreeLevelOffset), name: rpath},
			}
			if !disableDailyIndex {
				want = append(want,
					indexRecord{date: days, level: uint32(level), name: name},
					indexRecord{date: days, level: uint32(level + ReverseLevelOffset), name: rpath},
				)
			}

			br := reader.NewReader(bytes.NewReader(indexBuf.wb.Bytes()))
			for i := range want {
				var got indexRecord
				if err = got.Read(br); err != nil {
					t.Fatalf("disableDailyIndex=%v: read [%d]: got '%v', want %+v", disableDailyIndex, i, err, want[i])
				}
				if errs := verifyIndexRecord(&want[i], &got, version, version); len(errs) > 0 {
					t.Errorf("disableDailyIndex=%v: [%d] %+v\n%s", disableDailyIndex, i, got, strings.Join(errs, "\n"))
				}
			}

			var extra indexRecord
			if err = extra.Read(br); err != io.EOF {
				t.Errorf("disableDailyIndex=%v: read at end: got '%v', want '%v'", disableDailyIndex, err, io.EOF)
			}
		}
	})

	t.Run("dotless 600000 bytes overflow", func(t *testing.T) {
		name := bytes.Repeat([]byte{'a'}, 600000)

		// four copies alone need 2400052 bytes, two still 1200026
		for _, disableDailyIndex := range []bool{false, true} {
			indexBuf, err := parse(t, name, disableDailyIndex)
			assert.Equal(t, errBufOverflow, err)
			assert.Equal(t, 0, indexBuf.wb.Used)
		}
	})

	t.Run("name in the four copy window overflows", func(t *testing.T) {
		// two copies of a 131100 byte name fit the buffer, four need 524452
		name := bytes.Repeat([]byte{'a'}, 131100)

		if _, err := parse(t, name, false); err != errBufOverflow {
			t.Fatalf("parseName() got '%v', want '%v' for a name whose four copies exceed the buffer", err, errBufOverflow)
		}

		// with the daily index disabled only two copies are written, so the same
		// name still fits and must be written in full
		indexBuf, err := parse(t, name, true)
		if err != nil {
			t.Fatalf("parseName() with the daily index disabled got error: %v", err)
		}
		if want := 2 * (10 + 3 + len(name)); indexBuf.wb.Used != want {
			t.Errorf("parseName() wrote %d bytes, want %d", indexBuf.wb.Used, want)
		}
		if !bytes.Contains(indexBuf.wb.Bytes(), name) {
			t.Errorf("parseName() did not write the name into the record")
		}
	})

	t.Run("many ancestor rows overflow", func(t *testing.T) {
		var sb strings.Builder
		for i := 0; i < 20000; i++ {
			if i > 0 {
				sb.WriteByte('.')
			}
			sb.WriteString("aaaa")
		}
		name := []byte(sb.String())

		// one row per ancestor level cannot fit the buffer
		for _, disableDailyIndex := range []bool{false, true} {
			indexBuf, err := parse(t, name, disableDailyIndex)
			assert.Equal(t, errBufOverflow, err)
			assert.Equal(t, 0, indexBuf.wb.Used)
		}
	})

	t.Run("threshold is byte exact", func(t *testing.T) {
		// a dotless name has no ancestor rows, so with the daily index the buffer
		// holds exactly four rows of 10+uvarintLen+len bytes. The guard has to
		// count the 3 byte varint too: 131060..131061 byte names pass a guard
		// without it and panic in the fourth WriteBytes.
		for _, tc := range []struct {
			name string
			n    int
			fits bool
		}{
			{"131055 accepted", 131055, true},           // 4*(10+3+131055) = 524272
			{"131059 exact fit refused", 131059, false}, // 4*131072 = 524288
			{"131061 refused", 131061, false},           // 4*131074 = 524296
		} {
			name := bytes.Repeat([]byte{'a'}, tc.n)
			indexBuf, err := parse(t, name, false)
			if tc.fits {
				if err != nil {
					t.Fatalf("%s: parseName() got error: %v", tc.name, err)
				}
				if want := 4 * (10 + 3 + tc.n); indexBuf.wb.Used != want {
					t.Errorf("%s: parseName() wrote %d bytes, want %d", tc.name, indexBuf.wb.Used, want)
				}
				continue
			}
			if err != errBufOverflow {
				t.Fatalf("%s: parseName() got %v, want %v", tc.name, err, errBufOverflow)
			}
			assert.Equal(t, 0, indexBuf.wb.Used)
		}
	})

	t.Run("short ancestors do not count as full names", func(t *testing.T) {
		// "a." plus 120000 bytes: the ancestor row is just "a.", so the four
		// copies (480060 bytes) and that row fit the buffer. An estimate of one
		// full-name row per level (600075 bytes) refused such a name.
		name := append([]byte("a."), bytes.Repeat([]byte{'b'}, 120000)...)

		indexBuf, err := parse(t, name, false)
		if err != nil {
			t.Fatalf("parseName() got error: %v", err)
		}
		want := 4*(10+3+len(name)) + (10 + 1 + len("a."))
		if indexBuf.wb.Used != want {
			t.Errorf("parseName() wrote %d bytes, want %d", indexBuf.wb.Used, want)
		}
		if want >= len(indexBuf.wb.Body) {
			t.Fatalf("test name does not fit the buffer: %d", want)
		}
	})

	t.Run("long ancestor still overflows", func(t *testing.T) {
		// the ancestor row is nearly the full name, so five full rows are written
		name := append(bytes.Repeat([]byte{'b'}, 110000), ".c"...)
		indexBuf, err := parse(t, name, false)
		assert.Equal(t, errBufOverflow, err)
		assert.Equal(t, 0, indexBuf.wb.Used)
	})

	t.Run("known ancestors are not counted", func(t *testing.T) {
		// the long ancestor is already in newUniq, so only the four copies are written
		name := append(bytes.Repeat([]byte{'b'}, 110000), ".c"...)
		indexBuf := getIndexBuffer()
		defer releaseIndexBuffer(indexBuf)
		indexBuf.newUniq[string(name[:len(name)-1])] = true
		if len(name) > len(indexBuf.reverseName) {
			indexBuf.reverseName = make([]byte, len(name)*2)
		}
		reverseName := indexBuf.reverseName[:len(name)]
		RowBinary.ReverseBytesTo(reverseName, name)
		if err := u.parseName(name, reverseName, treeDate, days, version, false, indexBuf); err != nil {
			t.Fatalf("parseName() got error: %v", err)
		}
		if want := 4 * (10 + 3 + len(name)); indexBuf.wb.Used != want {
			t.Errorf("parseName() wrote %d bytes, want %d", indexBuf.wb.Used, want)
		}
	})

	t.Run("budget ignores the previous record", func(t *testing.T) {
		// the guard has to measure a fresh buffer: a record that fits must not be
		// rejected because an earlier record left the buffer nearly full
		indexBuf := getIndexBuffer()
		defer releaseIndexBuffer(indexBuf)

		// two copies of a 200000 byte name leave Used at 400026
		first := bytes.Repeat([]byte{'a'}, 200000)
		if len(first) > len(indexBuf.reverseName) {
			indexBuf.reverseName = make([]byte, len(first)*2)
		}
		reverseName := indexBuf.reverseName[:len(first)]
		RowBinary.ReverseBytesTo(reverseName, first)
		if err := u.parseName(first, reverseName, treeDate, days, version, true, indexBuf); err != nil {
			t.Fatalf("parseName(first) got error: %v", err)
		}
		if indexBuf.wb.Used == 0 {
			t.Fatalf("parseName(first) wrote nothing")
		}

		// four copies of a 62000 byte name need 248052 bytes and must fit
		second := bytes.Repeat([]byte{'b'}, 62000)
		if len(second) > len(indexBuf.reverseName) {
			indexBuf.reverseName = make([]byte, len(second)*2)
		}
		reverseName = indexBuf.reverseName[:len(second)]
		RowBinary.ReverseBytesTo(reverseName, second)
		if err := u.parseName(second, reverseName, treeDate, days, version, false, indexBuf); err != nil {
			t.Fatalf("parseName(second) got error: %v", err)
		}
		if want := 4 * (10 + 3 + len(second)); indexBuf.wb.Used != want {
			t.Errorf("parseName(second) wrote %d bytes, want %d", indexBuf.wb.Used, want)
		}
	})
}
