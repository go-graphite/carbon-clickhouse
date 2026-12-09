package carbon

import (
	"fmt"
	"net/http"
	"net/url"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"

	"go.uber.org/zap"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/receiver"
	"github.com/lomik/carbon-clickhouse/spool"
	"github.com/lomik/carbon-clickhouse/uploader"
	"github.com/lomik/carbon-clickhouse/writer"
	"github.com/lomik/zapwriter"
)

type App struct {
	sync.RWMutex
	Config           *Config
	Writer           *writer.Writer
	Uploaders        map[string]uploader.Uploader
	UDP              receiver.Receiver
	TCP              receiver.Receiver
	Pickle           receiver.Receiver
	Grpc             receiver.Receiver
	Prometheus       receiver.Receiver
	TelegrafHttpJson receiver.Receiver
	Collector        *Collector // (!!!) Should be re-created on every change config/modules
	Budget           *spool.Budget
	writeChan        chan *RowBinary.WriteBuffer
	exit             chan bool
	ConfigFilename   string
}

// debugHandlers remembers which /debug/ routes were registered on
// http.DefaultServeMux, so App can be started more than once (e.g. in
// tests) without panicking on duplicate pattern registration.
var debugHandlers sync.Map

// registerDebugHandler registers h under pattern on http.DefaultServeMux
// once; further registrations of the same pattern are ignored.
func registerDebugHandler(pattern string, h http.HandlerFunc) {
	if _, registered := debugHandlers.LoadOrStore(pattern, struct{}{}); registered {
		return
	}
	http.HandleFunc(pattern, h)
}

// New App instance
func New(configFilename string) *App {
	app := &App{
		exit:           make(chan bool),
		ConfigFilename: configFilename,
	}

	return app
}

// configure loads config from config file, schemas.conf, aggregation.conf
func (app *App) configure(exactConfig bool) error {
	cfg, err := ReadConfig(app.ConfigFilename, exactConfig)
	if err != nil {
		return err
	}

	// carbon-cache prefix
	if hostname, err := os.Hostname(); err == nil {
		hostname = strings.Replace(hostname, ".", "_", -1)
		cfg.Common.MetricPrefix = strings.Replace(cfg.Common.MetricPrefix, "{host}", hostname, -1)
	} else {
		cfg.Common.MetricPrefix = strings.Replace(cfg.Common.MetricPrefix, "{host}", "localhost", -1)
	}

	if cfg.Common.MetricEndpoint == "" {
		cfg.Common.MetricEndpoint = MetricEndpointLocal
	}

	if cfg.Common.MetricEndpoint != MetricEndpointLocal && cfg.Common.MetricEndpoint != MetricEndpointNone {
		u, err := url.Parse(cfg.Common.MetricEndpoint)

		if err != nil {
			return fmt.Errorf("common.metric-endpoint parse error: %s", err.Error())
		}

		if u.Scheme != "tcp" && u.Scheme != "udp" {
			return fmt.Errorf("common.metric-endpoint supports only tcp and udp protocols. %#v is unsupported", u.Scheme)
		}
	}

	err = cfg.TagDesc.Configure()
	if err != nil {
		return err
	}

	app.Config = cfg

	return nil
}

// ParseConfig loads config from config file
func (app *App) ParseConfig(exactConfig bool) error {
	app.Lock()
	defer app.Unlock()

	return app.configure(exactConfig)
}

// Stop all socket listeners
func (app *App) stopListeners() {
	logger := zapwriter.Logger("app")

	if app.TCP != nil {
		app.TCP.Stop()
		app.TCP = nil
		logger.Debug("finished", zap.String("module", "tcp"))
	}

	if app.Pickle != nil {
		app.Pickle.Stop()
		app.Pickle = nil
		logger.Debug("finished", zap.String("module", "pickle"))
	}

	if app.UDP != nil {
		app.UDP.Stop()
		app.UDP = nil
		logger.Debug("finished", zap.String("module", "udp"))
	}

	if app.Grpc != nil {
		app.Grpc.Stop()
		app.Grpc = nil
		logger.Debug("finished", zap.String("module", "grpc"))
	}

	if app.Prometheus != nil {
		app.Prometheus.Stop()
		app.Prometheus = nil
		logger.Debug("finished", zap.String("module", "prometheus"))
	}

	if app.TelegrafHttpJson != nil {
		app.TelegrafHttpJson.Stop()
		app.TelegrafHttpJson = nil
		logger.Debug("finished", zap.String("module", "telegraf_http_json"))
	}
}

func (app *App) stopAll() {
	logger := zapwriter.Logger("app")

	app.stopListeners()

	if app.Collector != nil {
		app.Collector.Stop()
		app.Collector = nil
		logger.Debug("finished", zap.String("module", "collector"))
	}

	if app.Writer != nil {
		app.Writer.Stop()
		app.Writer = nil
		logger.Debug("finished", zap.String("module", "writer"))
	}

	if app.Uploaders != nil {
		for n, u := range app.Uploaders {
			u.Stop()
			logger.Debug("finished", zap.String("module", "uploader"), zap.String("name", n))
		}
		app.Uploaders = nil
	}

	if app.Budget != nil {
		app.Budget.Stop()
		app.Budget = nil
		logger.Debug("finished", zap.String("module", "spool"))
	}

	if app.exit != nil {
		close(app.exit)
		app.exit = nil
		logger.Debug("close(app.exit)", zap.String("module", "app"))
	}
}

// Stop force stop all components
func (app *App) Stop() {
	app.Lock()
	defer app.Unlock()
	app.stopAll()
}

// Start starts
func (app *App) Start() (err error) {
	app.Lock()
	defer app.Unlock()

	defer func() {
		if err != nil {
			app.stopAll()
		}
	}()

	conf := app.Config

	runtime.GOMAXPROCS(conf.Common.MaxCPU)

	app.writeChan = make(chan *RowBinary.WriteBuffer)

	uploaders := make([]string, 0, len(conf.Upload))
	for t := range conf.Upload {
		uploaders = append(uploaders, t)
	}

	conf.Data.AutoInterval.SetDefault(conf.Data.FileInterval.Value())

	if err := os.MkdirAll(conf.Data.Path, 0755); err != nil {
		return err
	}

	/* BUDGET start */
	// The budget tracks the spool size and the free disk space and gates
	// the receivers (pause/resume with hysteresis). It resyncs the size
	// from the data dir, which exists by now.
	app.Budget = spool.NewBudget(conf.Data.Path, spool.Config{
		MaxSize: conf.Data.MaxSize.Value(),
		MinFree: conf.Data.MinFree.Value(),
	}, spool.StatfsFree)
	if err := app.Budget.Start(); err != nil {
		return err
	}
	/* BUDGET end */

	/* UPLOADER start */
	// Uploaders are created and started before the writer. Their
	// onFinished callback reports a fully uploaded chunk back to the
	// writer (writerRef) so it can delete it and release the spool space.
	// writerRef is assigned below, before the uploader goroutines start,
	// and the callback nil-guards it anyway for the window in which an
	// upload finishes before the writer is up (e.g. spool from a restart).
	// The callback must never take app locks: App.Stop holds them while
	// stopping the uploaders and would deadlock.
	var writerRef *writer.Writer

	app.Uploaders = make(map[string]uploader.Uploader, len(conf.Upload))
	for uploaderName, uploaderConfig := range conf.Upload {
		uploaderDir := filepath.Join(conf.Data.Path, uploaderName)
		if err := os.MkdirAll(uploaderDir, 0755); err != nil {
			return err
		}
		up, err := uploader.New(uploaderDir, uploaderName, uploaderConfig, func(name string) {
			if writerRef != nil {
				writerRef.Uploaded(name)
			}
		})
		if err != nil {
			return err
		}
		app.Uploaders[uploaderName] = up

		// debug cache dump
		if dumper, ok := up.(uploader.DebugCacheDumper); ok {
			func(uploaderName string, d uploader.DebugCacheDumper) {
				registerDebugHandler(fmt.Sprintf("/debug/upload/%s/cache/", uploaderName), func(w http.ResponseWriter, r *http.Request) {
					d.CacheDump(w)
				})
			}(uploaderName, dumper)
		}
	}
	/* UPLOADER create end */

	/* WRITER create */
	// onFinish enqueues every finished chunk into all uploaders (event
	// driven upload; the periodic rescan is only a safety net). acct
	// reports chunk sizes and write errors to the spool budget. The
	// uploaders map is captured as a local: it is never mutated after
	// this point, so the callback stays race-free.
	uploadersMap := app.Uploaders
	onFinish := func(name string) error {
		base := filepath.Base(name)
		for _, u := range uploadersMap {
			u.Enqueue(base)
		}
		return nil
	}

	writerRef = writer.New(
		app.writeChan,
		conf.Data.Path,
		conf.Data.ChunkMaxSize.Value(),
		conf.Data.AutoInterval,
		conf.Data.CompAlgo.CompAlgo,
		conf.Data.CompLevel,
		uploaders,
		onFinish,
		app.Budget,
	)
	app.Writer = writerRef

	// Install the resync skip: Resync must not count the chunk the writer
	// is filling (the writer's Add accounts it on rotation). The budget is
	// already running, so SetInProgress is mutex-guarded; at this point the
	// writer has not started, so no in-progress chunk exists yet and no
	// window can be missed. The predicate must be installed before the
	// writer starts producing files.
	app.Budget.SetInProgress(app.Writer.IsInProgress)
	/* WRITER create end */

	// Start the writer first: its Start links pre-existing chunks
	// synchronously (LinkAll), so the uploaders' initial scan sees the
	// whole backlog instead of waiting for the 30 s rescan.
	if err := app.Writer.Start(); err != nil {
		return err
	}
	/* WRITER start end */

	for _, uploader := range app.Uploaders {
		uploader.Start()
	}
	/* UPLOADER end */

	/* RECEIVER start */
	if conf.Tcp.Enabled {
		app.TCP, err = receiver.New(
			"tcp://"+conf.Tcp.Listen,
			app.Config.TagDesc,
			receiver.ParseThreads(runtime.GOMAXPROCS(-1)*2),
			receiver.WriteChan(app.writeChan),
			receiver.DropFuture(uint32(conf.Tcp.DropFuture.Value().Seconds())),
			receiver.DropPast(uint32(conf.Tcp.DropPast.Value().Seconds())),
			receiver.DropLongerThan(conf.Tcp.DropLongerThan),
			receiver.ReadTimeout(uint32(conf.Tcp.ReadTimeout.Value().Seconds())),
			receiver.BlacklistRegex(conf.Common.BlacklistRegex),
			receiver.WithAdmission(app.Budget),
		)

		if err != nil {
			return
		}

		registerDebugHandler("/debug/receive/tcp/dropped/", app.TCP.DroppedHandler)
	}

	if conf.Udp.Enabled {
		app.UDP, err = receiver.New(
			"udp://"+conf.Udp.Listen,
			app.Config.TagDesc,
			receiver.ParseThreads(runtime.GOMAXPROCS(-1)*2),
			receiver.WriteChan(app.writeChan),
			receiver.DropFuture(uint32(conf.Udp.DropFuture.Value().Seconds())),
			receiver.DropPast(uint32(conf.Udp.DropPast.Value().Seconds())),
			receiver.DropLongerThan(conf.Udp.DropLongerThan),
			receiver.BlacklistRegex(conf.Common.BlacklistRegex),
			receiver.WithAdmission(app.Budget),
		)

		if err != nil {
			return
		}

		registerDebugHandler("/debug/receive/udp/dropped/", app.UDP.DroppedHandler)
	}

	if conf.Pickle.Enabled {
		app.Pickle, err = receiver.New(
			"pickle://"+conf.Pickle.Listen,
			app.Config.TagDesc,
			receiver.ParseThreads(runtime.GOMAXPROCS(-1)*2),
			receiver.WriteChan(app.writeChan),
			receiver.DropFuture(uint32(conf.Pickle.DropFuture.Value().Seconds())),
			receiver.DropPast(uint32(conf.Pickle.DropPast.Value().Seconds())),
			receiver.DropLongerThan(conf.Pickle.DropLongerThan),
			receiver.BlacklistRegex(conf.Common.BlacklistRegex),
			receiver.WithAdmission(app.Budget),
		)

		if err != nil {
			return
		}

		registerDebugHandler("/debug/receive/pickle/dropped/", app.Pickle.DroppedHandler)
	}

	if conf.Grpc.Enabled {
		app.Grpc, err = receiver.New(
			"grpc://"+conf.Grpc.Listen,
			app.Config.TagDesc,
			receiver.WriteChan(app.writeChan),
			receiver.DropFuture(uint32(conf.Grpc.DropFuture.Value().Seconds())),
			receiver.DropPast(uint32(conf.Grpc.DropPast.Value().Seconds())),
			receiver.DropLongerThan(conf.Grpc.DropLongerThan),
			receiver.BlacklistRegex(conf.Common.BlacklistRegex),
			receiver.WithAdmission(app.Budget),
		)

		if err != nil {
			return
		}

		registerDebugHandler("/debug/receive/grpc/dropped/", app.Grpc.DroppedHandler)
	}

	if conf.Prometheus.Enabled {
		app.Prometheus, err = receiver.New(
			"prometheus://"+conf.Prometheus.Listen,
			app.Config.TagDesc,
			receiver.WriteChan(app.writeChan),
			receiver.DropFuture(uint32(conf.Prometheus.DropFuture.Value().Seconds())),
			receiver.DropPast(uint32(conf.Prometheus.DropPast.Value().Seconds())),
			receiver.DropLongerThan(conf.Prometheus.DropLongerThan),
			receiver.BlacklistRegex(conf.Common.BlacklistRegex),
			receiver.WithAdmission(app.Budget),
		)

		if err != nil {
			return
		}

		registerDebugHandler("/debug/receive/prometheus/dropped/", app.Prometheus.DroppedHandler)
	}

	if conf.TelegrafHttpJson.Enabled {
		app.TelegrafHttpJson, err = receiver.New(
			"telegraf+http+json://"+conf.TelegrafHttpJson.Listen,
			app.Config.TagDesc,
			receiver.WriteChan(app.writeChan),
			receiver.DropFuture(uint32(conf.TelegrafHttpJson.DropFuture.Value().Seconds())),
			receiver.DropPast(uint32(conf.TelegrafHttpJson.DropPast.Value().Seconds())),
			receiver.DropLongerThan(conf.TelegrafHttpJson.DropLongerThan),
			receiver.ConcatChar(conf.TelegrafHttpJson.Concat),
			receiver.BlacklistRegex(conf.Common.BlacklistRegex),
			receiver.WithAdmission(app.Budget),
		)

		if err != nil {
			return
		}

		registerDebugHandler("/debug/receive/telegraf_http_json/dropped/", app.TelegrafHttpJson.DroppedHandler)
	}
	/* RECEIVER end */

	/* COLLECTOR start */
	// metric-endpoint = "none" turns internal metrics off completely:
	// no collector, no stats collection.
	if app.Config.Common.Enabled && app.Config.Common.MetricEndpoint != MetricEndpointNone {
		app.Collector = NewCollector(app)
	}
	/* COLLECTOR end */

	return
}

// Reset cache in uploaders
func (app *App) Reset() {
	logger := zapwriter.Logger("app")
	logger.Info("resetting uploader caches")

	for n, u := range app.Uploaders {
		if v, ok := u.(uploader.UploaderWithReset); ok {
			logger.Info("reset cache", zap.String("module", "uploader"), zap.String("name", n))
			go v.Reset()
		}
	}
}

// Loop ...
func (app *App) Loop() {
	app.RLock()
	exitChan := app.exit
	app.RUnlock()

	if exitChan != nil {
		<-app.exit
	}
}
