package uploader

import (
	"compress/gzip"
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"go.uber.org/zap"

	"github.com/lomik/carbon-clickhouse/helper/stop"
)

// rescanInterval is the safety-net rescan period; normal operation is driven
// by the event queue (Base.Enqueue).
const rescanInterval = 30 * time.Second

type Base struct {
	stop.Struct
	sync.Mutex
	name       string
	path       string
	config     *Config
	queue      chan string
	inQueue    map[string]bool
	logger     *zap.Logger
	handler    func(ctx context.Context, logger *zap.Logger, filename string) (uint64, error) // upload single file
	query      string
	backoff    *backoff
	onFinished func(name string) // base name of the file after MarkAsFinished; may be nil

	stat struct {
		uploaded        uint32
		uploadedMetrics uint64
		uploadTime      uint64
		errors          uint32
		delay           int64
		unhandled       uint32 // @TODO: maxUnhandled
	}
}

func (u *Base) Stat(send func(metric string, value float64)) {
	uploaded := atomic.SwapUint32(&u.stat.uploaded, 0)
	send("uploaded", float64(uploaded))

	uploadedMetrics := atomic.SwapUint64(&u.stat.uploadedMetrics, 0)
	send("uploaded_metrics", float64(uploadedMetrics))

	uploadTime := atomic.SwapUint64(&u.stat.uploadTime, 0)
	send("upload_time", float64(uploadTime))

	errors := atomic.SwapUint32(&u.stat.errors, 0)
	send("errors", float64(errors))

	delay := atomic.LoadInt64(&u.stat.delay)
	send("delay", float64(delay))

	send("unhandled", float64(atomic.LoadUint32(&u.stat.unhandled)))
}

func (u *Base) scanDir(ctx context.Context) {
	var delay int64
	now := time.Now().Unix()
	flist, err := os.ReadDir(u.path)
	if err != nil {
		u.logger.Error("ReadDir failed", zap.Error(err))
		return
	}

	files := make([]string, 0)
	for _, f := range flist {
		if f.IsDir() {
			continue
		}
		if !strings.HasPrefix(f.Name(), "default.") {
			continue
		}

		fileName := filepath.Join(u.path, f.Name())
		stat, err := f.Info()
		if err != nil {
			// the file can vanish between ReadDir and Info: skip it,
			// the periodic rescan picks up whatever is left
			u.logger.Error("Info failed", zap.Error(err))
			continue
		}
		d := now - stat.ModTime().Unix()
		if delay < d {
			delay = d
		}
		files = append(files, fileName)
	}

	if delay >= 0 {
		atomic.StoreInt64(&u.stat.delay, delay)
	}
	n := uint32(len(files))
	atomic.StoreUint32(&u.stat.unhandled, n)

	if len(files) == 0 {
		return
	}

	// TODO (msaf1980): maybe load newest files first ?
	sort.Strings(files)

	for _, fn := range files {
		u.Lock()
		if u.inQueue[fn] {
			u.Unlock()
			continue
		} else {
			u.inQueue[fn] = true
		}
		u.Unlock()

		select {
		case u.queue <- fn:
			n--
			atomic.StoreUint32(&u.stat.unhandled, n)
			// pass
		case <-ctx.Done():
			return
		}
	}
}

// Enqueue adds a file for uploading. filename is the base name of the spool
// file (e.g. "default.123" or "default.123.lz4"); it is joined with the
// uploader directory. It never blocks: if the queue is full the file is
// dropped (and removed from inQueue) so that the periodic rescan picks it up.
func (u *Base) Enqueue(filename string) {
	fn := filepath.Join(u.path, filename)

	u.Lock()
	if u.inQueue[fn] {
		u.Unlock()
		return
	}
	u.inQueue[fn] = true
	u.Unlock()

	select {
	case u.queue <- fn:
		// pass
	default:
		// queue is full: drop it, the rescan will catch it later
		u.logger.Warn("upload queue is full, file will be retried by rescan",
			zap.String("filename", fn),
		)
		u.RemoveFromQueue(fn)
	}
}

func (u *Base) watchWorker(ctx context.Context) {
	// scan once at start, then only as a safety net
	u.scanDir(ctx)

	ticker := time.NewTicker(rescanInterval)
	defer ticker.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			u.scanDir(ctx)
		}
	}
}

func (u *Base) MarkAsFinished(filename string) {
	dn, fn := filepath.Split(filename)
	err := os.Rename(filename, filepath.Join(dn, "_"+fn))
	if err != nil {
		u.logger.Error("rename file failed",
			zap.String("filename", filename),
			zap.Error(err),
		)
	}
}

func (u *Base) RemoveFromQueue(filename string) {
	u.Lock()
	delete(u.inQueue, filename)
	u.Unlock()
}

func (u *Base) Start() error {
	return u.StartFunc(func() error {
		u.Go(u.watchWorker)

		for i := 0; i < u.config.Threads; i++ {
			u.Go(func(ctx context.Context) {
				u.uploadWorker(ctx)
			})
		}

		return nil
	})
}

func (u *Base) uploadWorker(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case filename := <-u.queue:
			u.handleFile(ctx, filename)
		}
	}
}

// handleFile uploads one file. It retries with the shared per-uploader backoff;
// while the backoff is active (the remote is presumed down) it probes /ping
// first and does not re-parse the file. On success the file is marked finished
// and onFinished is called with its base name. A vanished file (ErrNotExist) is
// dropped without a backoff penalty. The file is always removed from the queue
// on exit; the periodic rescan re-adds whatever is left.
func (u *Base) handleFile(ctx context.Context, filename string) {
	defer u.RemoveFromQueue(filename)

	if err := ctx.Err(); err != nil {
		return
	}

	logger := u.logger.With(zap.String("filename", filename))
	logger.Info("start handle")

	for {
		if err := u.backoff.Wait(ctx); err != nil {
			logger.Info("upload aborted", zap.Error(err))
			return
		}

		if u.backoff.Failing() {
			if err := u.ping(ctx); err != nil {
				atomic.AddUint32(&u.stat.errors, 1)
				logger.Debug("ping failed", zap.Error(err))
				u.backoff.Failure()
				continue
			}
		}

		startTime := time.Now()
		n, err := u.handler(ctx, logger, filename)

		duration := time.Since(startTime)
		atomic.AddUint64(&u.stat.uploadTime, uint64(duration.Milliseconds()))

		if err == nil {
			u.backoff.Success()
			atomic.AddUint32(&u.stat.uploaded, 1)
			atomic.AddUint64(&u.stat.uploadedMetrics, n)
			logger.Info("handle success",
				zap.Uint64("metrics", n),
				zap.Duration("time", duration),
			)

			u.MarkAsFinished(filename)
			if u.onFinished != nil {
				u.onFinished(filepath.Base(filename))
			}
			return
		}

		if errors.Is(err, os.ErrNotExist) {
			// the spool file was removed (e.g. its master was cleaned up):
			// drop it, no backoff penalty
			logger.Info("file is missing, dropped", zap.Error(err))
			return
		}

		atomic.AddUint32(&u.stat.errors, 1)
		logger.Error("handle failed",
			zap.Uint64("metrics", n),
			zap.Error(err),
			zap.Duration("time", duration),
		)
		u.backoff.Failure()
	}
}

// pingURL builds the /ping URL for a ClickHouse URL: scheme + host + path
// joined with "ping", without credentials and query string.
func pingURL(raw string) (string, error) {
	p, err := url.Parse(raw)
	if err != nil {
		return "", err
	}
	if p.Scheme == "" || p.Host == "" {
		return "", fmt.Errorf("ping URL %q is not a valid http(s) URL", redactURL(raw))
	}

	return (&url.URL{
		Scheme: p.Scheme,
		Host:   p.Host,
		Path:   strings.TrimRight(p.Path, "/") + "/ping",
	}).String(), nil
}

// redactURL strips credentials and query string (which may contain a password)
// from a URL, for safe logging and error messages.
func redactURL(raw string) string {
	p, err := url.Parse(raw)
	if err != nil {
		return "<invalid URL>"
	}
	p.User = nil
	p.RawQuery = ""
	p.Fragment = ""
	return p.String()
}

// ping probes the ClickHouse /ping endpoint with the uploader's http client.
// A non-200 response is an error.
func (u *Base) ping(ctx context.Context) error {
	target, err := pingURL(u.config.URL)
	if err != nil {
		return err
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, target, nil)
	if err != nil {
		return err
	}

	resp, err := u.config.client.Do(req)
	if err != nil {
		if ue, ok := err.(*url.Error); ok {
			return fmt.Errorf("ping %s: %w", redactURL(ue.URL), ue.Err)
		}
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
		return fmt.Errorf("ping %s: unexpected response status %d: %s", target, resp.StatusCode, string(body))
	}

	return nil
}

func compress(data *io.PipeReader) io.Reader {
	pr, pw := io.Pipe()
	gw := gzip.NewWriter(pw)

	go func() {
		_, err := io.Copy(gw, data)
		if err != nil {
			pw.CloseWithError(err)
			data.CloseWithError(err)
			return
		}

		err = gw.Close()
		if err != nil {
			pw.CloseWithError(err)
			data.CloseWithError(err)
			return
		}

		pw.Close()
		data.Close()
	}()

	return pr
}

func (u *Base) insertRowBinary(table string, data *io.PipeReader) error {
	p, err := url.Parse(u.config.URL)
	if err != nil {
		return err
	}

	q := p.Query()

	q.Set("query", fmt.Sprintf("INSERT INTO %s FORMAT RowBinary", table))
	p.RawQuery = q.Encode()
	queryURL := p.String()

	var req *http.Request

	if u.config.CompressData {
		req, err = http.NewRequest("POST", queryURL, compress(data))
		req.Header.Add("Content-Encoding", "gzip")
	} else {
		req, err = http.NewRequest("POST", queryURL, data)
	}

	if err != nil {
		return err
	}
	resp, err := u.config.client.Do(req)
	if err != nil {
		// http.Client errors embed the full URL including query credentials;
		// rewrap it with a redacted URL
		if ue, ok := err.(*url.Error); ok {
			return fmt.Errorf("%s: %w", redactURL(ue.URL), ue.Err)
		}
		return err
	}
	defer resp.Body.Close()

	body, _ := io.ReadAll(resp.Body)

	if exceptionCode := resp.Header.Get("X-Clickhouse-Exception-Code"); exceptionCode != "" && exceptionCode != "0" {
		return fmt.Errorf("clickhouse exception code %s, response status %d: %s", exceptionCode, resp.StatusCode, string(body))
	}

	if resp.StatusCode != 200 {
		return fmt.Errorf("clickhouse response status %d: %s", resp.StatusCode, string(body))
	}

	return nil
}
