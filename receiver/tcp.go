package receiver

import (
	"bytes"
	"context"
	"io"
	"net"
	"strings"
	"sync/atomic"
	"time"

	"go.uber.org/zap"
)

// TCP receive metrics from TCP connections
type TCP struct {
	Base
	parseChan chan *Buffer
	listener  *net.TCPListener
}

// Addr returns binded socket address. For bind port 0 in tests
func (rcv *TCP) Addr() net.Addr {
	if rcv.listener == nil {
		return nil
	}
	return rcv.listener.Addr()
}

func (rcv *TCP) Stat(send func(metric string, value float64)) {
	rcv.SendStat(send, "metricsReceived", "errors", "active", "futureDropped", "pastDropped", "tooLongDropped", "blacklistRegexDropped")
}

func (rcv *TCP) handleReadError(err error, logger *zap.Logger, buf *Buffer) {
	if err == io.EOF {
		if buf.Used > 0 {
			logger.Warn("unfinished line", zap.String("line", string(buf.Body[:buf.Used])))
		}
	} else {
		atomic.AddUint64(&rcv.stat.errors, 1)
		logger.Error("read failed", zap.Error(err))
	}
}

func (rcv *TCP) HandleConnection(conn net.Conn) {
	atomic.AddInt64(&rcv.stat.active, 1)
	defer atomic.AddInt64(&rcv.stat.active, -1)

	defer conn.Close()

	logger := rcv.logger.With(zap.String("peer", conn.RemoteAddr().String()))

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

	buffer := GetBuffer()

	var n int
	var err error
	var metrics_dropped uint64 = 0

	for {
		if rcv.readTimeoutSeconds == 0 {
			conn.SetReadDeadline(time.Time{})
		} else {
			conn.SetReadDeadline(time.Now().Add(time.Duration(rcv.readTimeoutSeconds) * time.Second))
		}
		n, err = conn.Read(buffer.Body[buffer.Used:])
		buffer.Used += n
		buffer.Time = uint32(time.Now().Unix())

		if err != nil {
			rcv.handleReadError(err, logger, buffer)
			break
		}

		chunkSize := bytes.LastIndexByte(buffer.Body[:buffer.Used], '\n') + 1

		if chunkSize == 0 && buffer.Used == len(buffer.Body) {
			atomic.AddUint64(&rcv.stat.tooLongDropped, 1)
			metrics_dropped += 1
			// drain from connection until newline, keeping data after it
			for {
				buffer.Used, err = conn.Read(buffer.Body[:])
				if err != nil {
					rcv.handleReadError(err, logger, buffer)
					break
				}
				if buffer.Used > 0 {
					if idx := bytes.IndexByte(buffer.Body[:buffer.Used], '\n'); idx >= 0 {
						// skip the oversized line including \n, keep remainder
						copy(buffer.Body[:], buffer.Body[idx+1:buffer.Used])
						buffer.Used = buffer.Used - idx - 1
						break
					}
				}
			}
			if err != nil {
				// error is handled before
				break
			}
			chunkSize = bytes.LastIndexByte(buffer.Body[:buffer.Used], '\n') + 1
		}

		if chunkSize > 0 {
			newBuffer := GetBuffer()

			if chunkSize < buffer.Used { // has unfinished data
				copy(newBuffer.Body[:], buffer.Body[chunkSize:buffer.Used])
				newBuffer.Used = buffer.Used - chunkSize
				buffer.Used = chunkSize
			}

			rcv.parseChan <- buffer
			buffer = newBuffer
		}
	}

	if metrics_dropped != 0 {
		logger.Warn("dropped metrics from connection because they exceed buffer size",
			zap.Int("buffer_size", len(buffer.Body)), zap.Uint64("metrics_dropped", metrics_dropped))
	}

}

// Listen bind port. Receive messages and send to out channel
func (rcv *TCP) Listen(addr *net.TCPAddr) error {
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
				rcv.PlainParser(ctx, rcv.parseChan)
			})
		}

		rcv.listener = tcpListener

		return nil
	})
}
