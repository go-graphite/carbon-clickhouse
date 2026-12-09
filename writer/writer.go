package writer

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"os"
	"path"
	"sync"
	"sync/atomic"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/config"
	"github.com/lomik/carbon-clickhouse/helper/stop"
	"github.com/lomik/zapwriter"
	"github.com/pierrec/lz4/v4"
	"go.uber.org/zap"
)

// cleanupInterval is how often the self-healing spool sweep runs.
const cleanupInterval = 10 * time.Second

// lz4CompressionLevel maps the configured [data] compression-level to an lz4
// v4 compression level. Values outside the documented 0-9 contract are
// clamped, not rejected, so existing installations still start after the
// v2->v4 upgrade: <=0 maps to lz4.Fast, 1..9 map 1:1 to lz4.Level1..
// lz4.Level9 and >9 clamps to lz4.Level9.
func lz4CompressionLevel(level int) lz4.CompressionLevel {
	if level < 1 {
		return lz4.Fast
	}
	if level > 9 {
		return lz4.Level9
	}
	switch level {
	case 1:
		return lz4.Level1
	case 2:
		return lz4.Level2
	case 3:
		return lz4.Level3
	case 4:
		return lz4.Level4
	case 5:
		return lz4.Level5
	case 6:
		return lz4.Level6
	case 7:
		return lz4.Level7
	case 8:
		return lz4.Level8
	default:
		return lz4.Level9
	}
}

type compWriter interface {
	Write([]byte) (int, error)
	Flush() error
	Close() error
}

// SpaceAccounting tracks how much of the spool directory is in use. It is
// implemented by *spool.Budget; the interface is declared here so the writer
// package does not depend on spool. All calls are guarded against a nil
// SpaceAccounting by the writer.
type SpaceAccounting interface {
	// Add accounts n bytes as in use (a chunk file was closed on disk).
	Add(n int64)
	// Release stops accounting n bytes (a chunk file was removed from disk).
	Release(n int64)
	// ReportWriteError reports a write or flush error, e.g. ENOSPC or EDQUOT.
	ReportWriteError(err error)
}

// Writer dumps all received data in prepared for clickhouse format
type Writer struct {
	stop.Struct
	sync.RWMutex
	stat struct {
		writtenBytes  uint32
		unhandled     uint32
		chunkInterval uint32
		writeErrors   uint32
	}
	inputChan    chan *RowBinary.WriteBuffer
	path         string
	maxSize      int64
	autoInterval *config.ChunkAutoInterval
	compAlgo     config.CompAlgo
	compLevel    int
	lz4Options   []lz4.Option    // prebuilt per-chunk lz4 writer options (see New)
	inProgress   map[string]bool // current writing files
	logger       *zap.Logger
	uploaders    []string
	onFinish     func(string) error
	acct         SpaceAccounting

	// failWrites is a test hook: when non-nil, writes and idle flushes fail
	// with the stored error before touching the output buffer.
	failWrites atomic.Pointer[error]
}

func New(in chan *RowBinary.WriteBuffer, path string, switchSize int64, autoInterval *config.ChunkAutoInterval, compAlgo config.CompAlgo, compLevel int, uploaders []string, onFinish func(string) error, acct SpaceAccounting) *Writer {
	finishCallback := func(fn string) error {
		if err := Link(fn, uploaders); err != nil {
			return err
		}

		if onFinish != nil {
			return onFinish(fn)
		}

		return nil
	}

	wr := &Writer{
		inputChan:    in,
		path:         path,
		maxSize:      switchSize,
		autoInterval: autoInterval,
		compAlgo:     compAlgo,
		compLevel:    compLevel,
		inProgress:   make(map[string]bool),
		logger:       zapwriter.Logger("writer"),
		uploaders:    uploaders,
		onFinish:     finishCallback,
		acct:         acct,
	}

	switch compAlgo {
	case config.CompAlgoLZ4:
		if compLevel < 0 || compLevel > 9 {
			wr.logger.Warn("clamping compression-level",
				zap.Int("level", compLevel),
				zap.Int("allowed-min", 0),
				zap.Int("allowed-max", 9),
			)
		}
		wr.lz4Options = []lz4.Option{
			lz4.BlockSizeOption(lz4.Block4Mb),
			// No ChecksumOption: v4's default keeps the frame content checksum
			// ON, matching v2, whose Header.NoChecksum=false also wrote one.
			// Spool integrity matters after disk-full truncations, so this
			// must not silently turn off (reviewer amendment).
			lz4.CompressionLevelOption(lz4CompressionLevel(compLevel)),
		}
	}

	return wr
}

func (w *Writer) Start() error {
	return w.StartFunc(func() error {
		// link pre-existing files
		if err := w.LinkAll(); err != nil {
			return err
		}
		if err := w.Cleanup(); err != nil {
			return err
		}
		w.Go(w.worker)
		w.Go(w.cleaner)
		return nil
	})
}

func (w *Writer) Stat(send func(metric string, value float64)) {
	writtenBytes := atomic.LoadUint32(&w.stat.writtenBytes)
	atomic.AddUint32(&w.stat.writtenBytes, -writtenBytes)
	send("writtenBytes", float64(writtenBytes))

	send("unhandled", float64(atomic.LoadUint32(&w.stat.unhandled)))
	send("chunkInterval_s", float64(atomic.LoadUint32(&w.stat.chunkInterval)))
	send("writeErrors", float64(atomic.LoadUint32(&w.stat.writeErrors)))
}

func (w *Writer) IsInProgress(filename string) bool {
	w.RLock()
	v := w.inProgress[filename]
	w.RUnlock()
	return v
}

func (w *Writer) worker(ctx context.Context) {
	var out *os.File
	var cwr compWriter
	var outBuf *bufio.Writer
	var fn string // current filename
	var size int64
	var start time.Time
	var chunkInterval time.Duration
	var broken bool     // current chunk hit a write/flush error; rotate on next tick
	var errLogged bool  // log at most one write error per chunk
	var brokenErr error // first error that broke the current chunk

	cwrClose := func() {
		if cwr != nil {
			if err := cwr.Close(); err != nil {
				w.logger.Error("CompWriter close failed", zap.Error(err))
			}
		}
	}

	// reportWriteError counts a write/flush error, reports it to the space
	// accounting and abandons the current chunk. A chunk that is already
	// broken is a no-op: one genuinely failed write/flush call == exactly
	// one count and one report, and buffers arriving afterwards are failed
	// with the stored error instead of retrying I/O on a dead chunk.
	reportWriteError := func(err error) {
		if broken {
			return
		}
		broken = true
		brokenErr = err
		atomic.AddUint32(&w.stat.writeErrors, 1)
		if w.acct != nil {
			w.acct.ReportWriteError(err)
		}
		if !errLogged {
			errLogged = true
			w.logger.Error("chunk write failed, abandoning chunk", zap.String("filename", fn), zap.Error(err))
		}
	}

	// closeChunk closes the current chunk and accounts its on-disk size
	// before the onFinish callback is invoked for it.
	closeChunk := func() {
		if out == nil {
			return
		}

		outBuf.Flush()
		cwrClose()
		out.Close()

		if w.acct != nil {
			if fi, err := os.Stat(fn); err == nil {
				w.acct.Add(fi.Size())
			} else {
				w.logger.Warn("stat of closed chunk failed", zap.String("filename", fn), zap.Error(err))
			}
		}
	}

	defer func() {
		if out != nil {
			outBuf.Flush()
			cwrClose()
			out.Close()

			w.logger.Info("chunk switched", zap.String("filename", fn), zap.Int64("size", size))
		}
	}()

	// close old file, open new
	rotateCheck := func() {
		if out != nil {
			if w.maxSize == 0 || size < w.maxSize {
				now := time.Now()
				prevInterval := w.autoInterval.GetDefault()
				u := int(atomic.LoadUint32(&w.stat.unhandled))
				interval := w.autoInterval.GetInterval(u)
				if interval != prevInterval {
					w.logger.Info("chunk interval changed", zap.String("interval", interval.String()))
					atomic.StoreUint32(&w.stat.chunkInterval, uint32(interval.Seconds()))
				}

				chunkInterval = now.Sub(start)
				if chunkInterval < interval && !broken {
					return
				}
			} else {
				chunkInterval = time.Since(start)
			}

			closeChunk()

			w.logger.Info("chunk switched", zap.String("filename", fn), zap.Int64("size", size), zap.Float64("time", float64(chunkInterval.Nanoseconds())/1000000000.0))

			out = nil
			cwr = nil
			outBuf = nil
			size = 0
			broken = false
			errLogged = false
			brokenErr = nil
		}

		var err error

	OpenLoop:
		for {
			go func(filename string) {
				if filename == "" || w.onFinish == nil {
					return
				}

				if err := w.onFinish(filename); err != nil {
					w.logger.Error("onFinish callback failed", zap.String("filename", filename), zap.Error(err))
				}
			}(fn)

			// replace fn in inProgress
			w.Lock()
			delete(w.inProgress, fn)

			var fileExtension string
			switch w.compAlgo {
			case config.CompAlgoLZ4:
				fileExtension = RowBinary.Lz4Extension
			}

			fn = path.Join(w.path, fmt.Sprintf("default.%d%s", time.Now().UnixNano(), fileExtension))
			w.inProgress[fn] = true
			w.Unlock()

			out, err = os.OpenFile(fn, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)

			start = time.Now()

			if err != nil {
				w.logger.Error("create failed", zap.String("filename", fn), zap.Error(err))

				// check exit channel
				select {
				case <-ctx.Done():
					break OpenLoop
				default:
				}

				// try and spam to error log every second
				time.Sleep(time.Second)

				continue OpenLoop
			}

			var wr io.Writer
			switch w.compAlgo {
			case config.CompAlgoNone:
				wr = out
			case config.CompAlgoLZ4:
				lz4w := lz4.NewWriter(out)
				if aerr := lz4w.Apply(w.lz4Options...); aerr != nil {
					// The options are pre-validated by clamping in New, so
					// this can only happen on a programmer error. Treat it
					// like a chunk-open failure: log, drop the file and
					// retry through OpenLoop.
					out.Close()
					w.logger.Error("lz4 writer options rejected", zap.String("filename", fn), zap.Error(aerr))

					// check exit channel
					select {
					case <-ctx.Done():
						break OpenLoop
					default:
					}

					time.Sleep(time.Second)

					continue OpenLoop
				}
				cwr = lz4w
				wr = lz4w
			}

			outBuf = bufio.NewWriterSize(wr, 1024*1024)
			break OpenLoop
		}
	}

	// open first file
	rotateCheck()

	tickerC := make(chan struct{}, 1)

	go func() {
		for {
			select {
			case <-ctx.Done():
				return
			case <-time.After(100 * time.Millisecond):
				select {
				case tickerC <- struct{}{}:
					// pass
				case <-ctx.Done():
					return
				}
			}
		}
	}()

	write := func(b *RowBinary.WriteBuffer) {
		if broken {
			// The chunk is dead: do not retry I/O on it and do not count
			// another error (the failure was counted when it broke). Fail
			// confirm-required buffers with the stored error and release.
			if b.ConfirmRequired() {
				b.Fail(brokenErr)
			}
			b.Release()
			return
		}

		var err error
		if e := w.failWrites.Load(); e != nil {
			err = *e
		} else {
			_, err = outBuf.Write(b.Body[:b.Used])
			if err == nil && b.ConfirmRequired() {
				err = outBuf.Flush()
			}
		}

		if err != nil {
			reportWriteError(err)
			if b.ConfirmRequired() {
				b.Fail(err)
			}
		} else {
			if b.ConfirmRequired() {
				b.Confirm()
			}
			size += int64(b.Used)
			atomic.AddUint32(&w.stat.writtenBytes, uint32(b.Used))
		}
		b.Release()
	}

	for {
		select {
		case b := <-w.inputChan:
			write(b)
		case <-tickerC:
			rotateCheck()
		case <-ctx.Done():
			return
		default: // outBuf flush if nothing received
			// A broken chunk is not flushed again (bufio keeps a sticky
			// error, so every pass would re-report); the buffered ticker
			// still rotates the chunk via the select below on the next
			// tick, so nothing is skipped but the retry I/O.
			if !broken {
				if e := w.failWrites.Load(); e != nil {
					reportWriteError(*e)
				} else {
					if err := outBuf.Flush(); err != nil {
						reportWriteError(err)
					}

					if cwr != nil {
						if err := cwr.Flush(); err != nil {
							reportWriteError(err)
						}
					}
				}
			}

			select {
			case b := <-w.inputChan:
				write(b)
			case <-tickerC:
				rotateCheck()
			case <-ctx.Done():
				return
			}
		}
	}
}

func (w *Writer) cleaner(ctx context.Context) {
	ticker := time.NewTicker(cleanupInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := w.Cleanup(); err != nil {
				w.logger.Error("cleanup failed", zap.Error(err))
			}
		}
	}
}
