package receiver

import (
	"encoding/binary"
	"fmt"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"github.com/lomik/graphite-pickle/framing"
	"go.uber.org/zap"
	"golang.org/x/net/context"
)

// maxPickleMessageSize bounds one pickle frame. Keep in sync with og-rek's
// MaxBinStringLen (vendor/github.com/lomik/og-rek), which rejects inner
// strings above it: raising this without raising that starts failing
// legitimate BINSTRINGs between the two values. og-rek additionally caps the
// decoder's per-message working set (stack/memo/opcode counts, see its
// ogorek.go), sized so every legitimate graphite pickle up to this limit still
// decodes. Measured peak heap of one frame: ~256 MiB for a single legal 64 MiB
// BINSTRING (bounded only here), 0.4-0.8 GiB for a legal dense frame (its own
// decoded tree) and up to ~0.7 GiB for the worst attack shape the caps admit.
const maxPickleMessageSize = 67108864

// Pickle receive metrics from TCP connections
type Pickle struct {
	Base
	listener  *net.TCPListener
	parseChan chan []byte
}

// Addr returns binded socket address. For bind port 0 in tests
func (rcv *Pickle) Addr() net.Addr {
	if rcv.listener == nil {
		return nil
	}
	return rcv.listener.Addr()
}

func (rcv *Pickle) Stat(send func(metric string, value float64)) {
	rcv.SendStat(send, "metricsReceived", "messagesReceived", "errors", "active", "futureDropped", "pastDropped",
		"tooLongDropped", "blacklistRegexDropped")
}

func (rcv *Pickle) HandleConnection(conn net.Conn) {
	framedConn, _ := framing.NewConn(conn, byte(4), binary.BigEndian)
	defer func() {
		if r := recover(); r != nil {
			rcv.logger.Error("panic recovered", zap.String("traceback", fmt.Sprint(r)))
		}
	}()

	atomic.AddInt64(&rcv.stat.active, 1)
	defer atomic.AddInt64(&rcv.stat.active, -1)

	defer conn.Close()

	finished := make(chan bool)
	defer close(finished)

	rcv.Go(func(ctx context.Context) {
		select {
		case <-finished:
			return
		case <-ctx.Done():
			conn.Close()
			return
		}
	})

	framedConn.MaxFrameSize = uint(maxPickleMessageSize)

	for {
		conn.SetReadDeadline(time.Now().Add(2 * time.Minute))
		data, err := framedConn.ReadFrame()
		if err == framing.ErrPrefixLength {
			atomic.AddUint64(&rcv.stat.errors, 1)
			rcv.logger.Warn("bad message size")
			return
		} else if err != nil {
			if err != io.EOF {
				atomic.AddUint64(&rcv.stat.errors, 1)
				rcv.logger.Warn("can't read message body", zap.Error(err))
			}
			return
		}

		rcv.parseChan <- data
	}
}

// Listen bind port. Receive messages and send to out channel
func (rcv *Pickle) Listen(addr *net.TCPAddr) error {
	return rcv.StartFunc(func() error {

		tcpListener, err := net.ListenTCP("tcp", addr)
		if err != nil {
			return err
		}

		rcv.Go(func(ctx context.Context) {
			<-ctx.Done()
			tcpListener.Close()
		})

		handler := rcv.HandleConnection

		rcv.Go(func(ctx context.Context) {
			defer tcpListener.Close()

			for {

				conn, err := tcpListener.Accept()
				if err != nil {
					if strings.Contains(err.Error(), "use of closed network connection") {
						break
					}
					rcv.logger.Warn("failed to accept connection", zap.Error(err))
					continue
				}

				rcv.Go(func(ctx context.Context) {
					handler(conn)
				})
			}

		})

		for i := 0; i < rcv.parseThreads; i++ {
			rcv.Go(func(ctx context.Context) {
				rcv.PickleParser(ctx, rcv.parseChan)
			})
		}

		rcv.listener = tcpListener

		return nil
	})
}
