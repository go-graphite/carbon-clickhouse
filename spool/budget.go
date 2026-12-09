package spool

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/lomik/carbon-clickhouse/helper/stop"
	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// Budget check interval, size resync interval.
const (
	checkInterval   = time.Second
	resyncInterval  = 60 * time.Second
	hysteresisDivis = 10
)

// FreeSpaceFunc returns the free space in bytes on the filesystem containing path.
type FreeSpaceFunc func(path string) (free uint64, err error)

// InProgressFunc reports whether the spool file at the given full path is
// currently being written by the writer. It is consulted with the joined
// full path filepath.Join(budgetPath, fileName), the same format the writer
// keys its inProgress map by.
type InProgressFunc func(path string) bool

// Config controls the spool budget.
type Config struct {
	// MaxSize is the maximum spool size in bytes. 0 means unlimited.
	MaxSize int64
	// MinFree is the minimum free disk space in bytes. The budget pauses
	// ingestion below it and resumes min-free + min-free/10 above it.
	MinFree int64
}

// Budget tracks spool size and free disk space and exposes a pause/resume
// gate with hysteresis for receivers. It pauses when the spool reaches
// MaxSize, free space drops below MinFree, or a write returned ENOSPC/EDQUOT,
// and resumes only when the (looser) resume conditions are met again.
type Budget struct {
	stop.Struct
	logger *zap.Logger

	path   string
	cfg    Config
	freeFn FreeSpaceFunc

	size      atomic.Int64
	freeBytes atomic.Uint64 // last known free space
	accepting atomic.Bool   // mirror of the state guarded by mu

	mu           sync.Mutex
	forced       bool           // paused by ENOSPC/EDQUOT, cleared only by a resume-condition Evaluate
	pauses       int            // transitions to paused since last Stat
	changed      chan struct{}  // closed on the next Accepting flip, then replaced
	inProgressFn InProgressFunc // consulted by Resync; nil disables the skip
}

func NewBudget(path string, cfg Config, free FreeSpaceFunc) *Budget {
	if free == nil {
		free = StatfsFree
	}
	b := &Budget{
		logger: zapwriter.Logger("spool"),
		path:   path,
		cfg:    cfg,
		freeFn: free,
	}
	b.accepting.Store(true)
	b.changed = make(chan struct{})
	return b
}

// Start resyncs and evaluates the budget once, then runs the check loop.
func (b *Budget) Start() error {
	return b.StartFunc(func() error {
		if err := b.Resync(); err != nil {
			b.logger.Warn("spool resync failed", zap.String("path", b.path), zap.Error(err))
		}
		b.Evaluate()
		b.Go(b.loop)
		return nil
	})
}

func (b *Budget) loop(ctx context.Context) {
	check := time.NewTicker(checkInterval)
	defer check.Stop()
	resync := time.NewTicker(resyncInterval)
	defer resync.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-check.C:
			b.Evaluate()
		case <-resync.C:
			if err := b.Resync(); err != nil {
				b.logger.Warn("spool resync failed", zap.String("path", b.path), zap.Error(err))
			}
		}
	}
}

// Accepting reports whether new data may be spooled.
func (b *Budget) Accepting() bool {
	return b.accepting.Load()
}

// Changed returns a channel closed on the next Accepting flip. Call it again
// for the next flip.
func (b *Budget) Changed() <-chan struct{} {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.changed
}

// Add accounts n bytes of spool data (call when a chunk file is closed).
func (b *Budget) Add(n int64) {
	b.size.Add(n)
}

// Release stops accounting n bytes of spool data (call when a chunk file is removed).
func (b *Budget) Release(n int64) {
	b.size.Add(-n)
}

// ReportWriteError inspects a write error. ENOSPC/EDQUOT forces an immediate
// pause; it clears only on a later Evaluate that meets the resume condition.
func (b *Budget) ReportWriteError(err error) {
	if err == nil {
		return
	}
	if !errors.Is(err, syscall.ENOSPC) && !errors.Is(err, syscall.EDQUOT) {
		return
	}

	b.mu.Lock()
	b.forced = true
	b.setAcceptingLocked(false, "write-error")
	b.mu.Unlock()
}

// SetInProgress registers a predicate that Resync consults with the full
// file path of every top-level "default.*" candidate; files for which it
// returns true are excluded from the resync total (they are accounted
// incrementally by the writer's Add on rotation, so including them here
// would double-count the chunk being written). nil disables it. Safe to
// call while the budget loop runs (guarded by b.mu, like forced/pauses).
func (b *Budget) SetInProgress(fn InProgressFunc) {
	b.mu.Lock()
	b.inProgressFn = fn
	b.mu.Unlock()
}

// Resync sums the size of top-level "default.*" regular files in path and
// replaces the tracked spool size with it. Files reported in progress by the
// registered InProgressFunc are skipped.
func (b *Budget) Resync() error {
	entries, err := os.ReadDir(b.path)
	if err != nil {
		return err
	}

	var total int64
	for _, entry := range entries {
		if entry.IsDir() || !strings.HasPrefix(entry.Name(), "default.") {
			continue
		}
		full := filepath.Join(b.path, entry.Name())
		b.mu.Lock()
		fn := b.inProgressFn
		b.mu.Unlock()
		if fn != nil && fn(full) {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			b.logger.Warn("spool stat failed", zap.String("file", entry.Name()), zap.Error(err))
			continue
		}
		if !info.Mode().IsRegular() {
			continue
		}
		total += info.Size()
	}

	b.size.Store(total)
	return nil
}

// Evaluate applies the pause/resume thresholds now. It is safe to call
// concurrently and is exported for tests and the writer.
func (b *Budget) Evaluate() {
	size := b.size.Load()

	free, err := b.freeFn(b.path)
	if err != nil {
		b.logger.Warn("statfs failed", zap.String("path", b.path), zap.Error(err))
		free = b.freeBytes.Load()
	} else {
		b.freeBytes.Store(free)
	}

	b.mu.Lock()
	defer b.mu.Unlock()

	resumeFree := uint64(b.cfg.MinFree + b.cfg.MinFree/hysteresisDivis)
	resumeOK := (b.cfg.MaxSize == 0 || size <= b.cfg.MaxSize*9/hysteresisDivis) && free >= resumeFree

	if b.forced {
		// A forced pause clears only on an Evaluate that meets the resume condition.
		if resumeOK {
			b.forced = false
			b.setAcceptingLocked(true, "")
		} else {
			b.setAcceptingLocked(false, "write-error")
		}
		return
	}

	if b.accepting.Load() {
		switch {
		case b.cfg.MaxSize > 0 && size >= b.cfg.MaxSize:
			b.setAcceptingLocked(false, "max-size")
		case free < uint64(b.cfg.MinFree):
			b.setAcceptingLocked(false, "min-free")
		}
	} else if resumeOK {
		b.setAcceptingLocked(true, "")
	}
}

// setAcceptingLocked flips the gate state, logs the transition and broadcasts.
// The caller must hold b.mu.
func (b *Budget) setAcceptingLocked(accepting bool, reason string) {
	if b.accepting.Swap(accepting) == accepting {
		return
	}

	fields := []zapcore.Field{
		zap.Int64("size", b.size.Load()),
		zap.Uint64("free", b.freeBytes.Load()),
	}

	if accepting {
		b.logger.Info("spool budget resumed", fields...)
	} else {
		b.pauses++
		b.logger.Warn("spool budget paused", append(fields, zap.String("reason", reason))...)
	}

	close(b.changed)
	b.changed = make(chan struct{})
}

// Stat exports size, free, accepting (1/0) and pauses (transitions to paused
// since the last Stat).
func (b *Budget) Stat(send func(metric string, value float64)) {
	send("size", float64(b.size.Load()))
	send("free", float64(b.freeBytes.Load()))
	if b.Accepting() {
		send("accepting", 1)
	} else {
		send("accepting", 0)
	}

	b.mu.Lock()
	send("pauses", float64(b.pauses))
	b.pauses = 0
	b.mu.Unlock()
}
