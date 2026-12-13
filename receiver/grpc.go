package receiver

import (
	"errors"
	"net"
	"sync"
	"time"

	"golang.org/x/net/context"
	"google.golang.org/grpc"
	"google.golang.org/grpc/reflection"

	"github.com/golang/protobuf/ptypes/empty"
	pb "github.com/lomik/carbon-clickhouse/grpc"
	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/tags"
	"go.uber.org/zap"
)

// DefaultMaxConcurrentStreams is the number of HTTP/2 streams a single gRPC
// connection may have in flight when max-concurrent-streams is not configured.
// Every in-flight Store call pins a WriteBuffer until the writer takes it, so
// this bounds the buffers one connection can retain. The bound is per
// connection: a peer that opens several connections multiplies it. The decoded
// request is also held while a call is in flight. grpc-go's 4 MiB receive
// limit bounds the serialized message, not its decoded size: every metric and
// point is a separate heap object, so the decoded payload can take
// substantially more memory than 4 MiB. No tight per-connection memory bound
// follows from the stream limit alone.
const DefaultMaxConcurrentStreams uint32 = 256

// effectiveMaxConcurrentStreams is the stream limit Listen advertises: the
// configured value, or DefaultMaxConcurrentStreams when unset (0).
func (g *GRPC) effectiveMaxConcurrentStreams() uint32 {
	if g.maxConcurrentStreams == 0 {
		return DefaultMaxConcurrentStreams
	}
	return g.maxConcurrentStreams
}

// GRPC receive metrics from GRPC connections
type GRPC struct {
	Base
	listener             *net.TCPListener
	maxConcurrentStreams uint32

	// onDispose is a test hook: doStore calls it with the error after it has
	// failed and released a write buffer on a cancelled-context early return.
	// Production never sets it (writer.failWrites is the same pattern).
	onDispose func(err error)
}

// Init applies the generic receiver options to the embedded Base, then the
// gRPC-specific ones to the receiver itself. Options that are meaningless for
// the other receivers type-switch on *GRPC, which Base alone does not satisfy.
func (g *GRPC) Init(logger *zap.Logger, config tags.TagConfig, opts ...Option) {
	g.Base.Init(logger, config, opts...)

	for _, optApply := range opts {
		if err := optApply(g); err != nil {
			logger.Error("receiver option", zap.Error(err))
		}
	}
}

// MaxConcurrentStreams creates option for New constructor. It bounds the
// concurrent streams, and so the in-flight write buffers, of every gRPC peer.
func MaxConcurrentStreams(n uint32) Option {
	return func(r interface{}) error {
		if t, ok := r.(*GRPC); ok {
			t.maxConcurrentStreams = n
		}
		return nil
	}
}

// Addr returns binded socket address. For bind port 0 in tests
func (g *GRPC) Addr() net.Addr {
	if g.listener == nil {
		return nil
	}
	return g.listener.Addr()
}

func (g *GRPC) Stat(send func(metric string, value float64)) {
	g.SendStat(send, "metricsReceived", "errors", "futureDropped", "pastDropped", "tooLongDropped", "blacklistRegexDropped")
}

// Listen bind port. Receive messages and send to out channel
func (g *GRPC) Listen(addr *net.TCPAddr) error {
	return g.StartFunc(func() error {

		tcpListener, err := net.ListenTCP("tcp", addr)
		if err != nil {
			return err
		}

		maxStreams := g.effectiveMaxConcurrentStreams()

		g.logger.Info("grpc max concurrent streams", zap.Uint32("max", maxStreams))
		s := grpc.NewServer(grpc.MaxConcurrentStreams(maxStreams))
		pb.RegisterCarbonServer(s, g)
		// Register reflection service on gRPC server.
		reflection.Register(s)

		g.Go(func(ctx context.Context) {
			<-ctx.Done()
			s.Stop()
		})

		g.Go(func(ctx context.Context) {
			defer s.Stop()

			if err := s.Serve(tcpListener); err != nil {
				g.logger.Fatal("failed to serve", zap.Error(err))
			}

		})

		g.listener = tcpListener

		return nil
	})
}

func (g *GRPC) doStore(requestCtx context.Context, in *pb.Payload, confirmRequired bool) error {
	// validate
	if in == nil {
		return nil
	}

	if in.Metrics == nil {
		return nil
	}

	pointsCount := uint32(0)

	for i := 0; i < len(in.Metrics); i++ {
		m := in.Metrics[i]

		if m == nil {
			return errors.New("metric is empty")
		}

		if len(m.Metric) == 0 {
			return errors.New("name is empty")
		}

		if len(m.Metric) > 16384 {
			return errors.New("name too long")
		}

		if m.Points == nil || len(m.Points) == 0 {
			return errors.New("points is empty")
		}

		name, err := tags.Graphite(g.Tags, m.Metric)
		if err != nil {
			return err
		}
		m.Metric = name

		pointsCount += uint32(len(m.Points))
	}

	// save to buffers
	now := uint32(time.Now().Unix())

	var wg *sync.WaitGroup
	var errorChan chan error

	if confirmRequired {
		wg = new(sync.WaitGroup)
		errorChan = make(chan error, 1)
	}

	var receverCtx context.Context
	// hack for get private exit channel
	g.WithCtx(func(c context.Context) {
		receverCtx = c
	})

	// The write buffer is checked out lazily, on the first point that survives
	// the drop rules, and is always written to immediately after the checkout.
	// A payload whose points are all dropped therefore pins no buffer at all,
	// and a StoreSync request takes no confirm count it would have to release.
	var wb *RowBinary.WriteBuffer

	for i := 0; i < len(in.Metrics); i++ {
		m := in.Metrics[i]

		for j := 0; j < len(m.Points); j++ {
			if g.isDropString(m.Metric, now, m.Points[j].Timestamp, m.Points[j].Value) {
				continue
			}

			if wb == nil || !wb.CanWriteGraphitePoint(len(m.Metric)) {
				if wb != nil {
					if err := g.handOff(wb, receverCtx, requestCtx); err != nil {
						// The hand-off was abandoned: the buffer is still ours.
						g.disposeBuffer(wb, err)
						return err
					}
				}

				wb = RowBinary.GetWriterBufferWithConfirm(wg, errorChan)
			}

			wb.WriteGraphitePoint(
				[]byte(m.Metric),
				m.Points[j].Value,
				m.Points[j].Timestamp,
				now,
			)
		}
	}

	if wb == nil {
		// Every point was dropped: no buffer was checked out, so there is
		// nothing to queue on writeChan and nothing to confirm.
		return nil
	}

	if err := g.handOff(wb, receverCtx, requestCtx); err != nil {
		// Same as above: the abandoned hand-off leaves the buffer ours.
		g.disposeBuffer(wb, err)
		return err
	}

	if confirmRequired {
		wg.Wait()

		select {
		case err := <-errorChan:
			return err
		default:
		}
	}

	return nil
}

// handOff queues a write buffer on writeChan, or gives up when the receiver or
// the request goes away first: passing the buffer on is what transfers its
// confirm to the writer. A non-nil error means writeChan never took it, so the
// caller still owns it and must dispose of it (disposeBuffer).
func (g *GRPC) handOff(wb *RowBinary.WriteBuffer, receverCtx, requestCtx context.Context) error {
	select {
	case g.writeChan <- wb:
		return nil
	case <-receverCtx.Done():
		return errors.New("receiver stopped")
	case <-requestCtx.Done():
		return errors.New("request canceled")
	}
}

// disposeBuffer fails a write buffer that still owes a confirmation and then
// returns it to the pool. Every doStore exit path that owns a checked-out
// buffer must go through here: a buffer dropped without Fail keeps the
// wg.Add(1) it took at checkout - the Add-without-confirm shape of the audited
// StoreSync hang - and a buffer dropped without Release loses its pooled
// half-megabyte to the collector. Fail must run before Release: a released
// buffer is immediately reusable, and a concurrent checkout resets it - the
// next Get nils the WaitGroup and the confirm channel - so a Fail after
// Release would nil-panic or fail another request's confirmation.
func (g *GRPC) disposeBuffer(wb *RowBinary.WriteBuffer, err error) {
	if wb.ConfirmRequired() {
		wb.Fail(err)
	}
	wb.Release()

	if g.onDispose != nil {
		g.onDispose(err)
	}
}

func (g *GRPC) Store(ctx context.Context, in *pb.Payload) (*empty.Empty, error) {
	err := g.doStore(ctx, in, false)
	if err != nil {
		return nil, err
	}

	return &empty.Empty{}, nil
}

func (g *GRPC) StoreSync(ctx context.Context, in *pb.Payload) (*empty.Empty, error) {
	err := g.doStore(ctx, in, true)
	if err != nil {
		return nil, err
	}

	return &empty.Empty{}, nil
}
