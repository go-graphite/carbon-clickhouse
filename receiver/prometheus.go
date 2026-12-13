package receiver

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net"
	"net/http"
	"sync/atomic"
	"time"

	"github.com/gogo/protobuf/proto"
	"github.com/golang/snappy"
	"go.uber.org/zap"

	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/pb"
	"github.com/lomik/carbon-clickhouse/helper/prompb"
	"github.com/lomik/carbon-clickhouse/helper/tags"
)

var nameLabel = []byte("\n\b__name__\x12")

type PrometheusRemoteWrite struct {
	Base
	listener *net.TCPListener
}

func (rcv *PrometheusRemoteWrite) unpackFast(ctx context.Context, bufBody []byte) error {
	// The writer is created first to have the writer.now written at execution time
	writer := RowBinary.NewWriter(ctx, rcv.writeChan)

	b := bufBody
	var err error
	var ts []byte
	var sample []byte

	metricBuffer := newPrometheusMetricBuffer()

	var metric []string
	var samplesOffset int

	var value float64
	var timestamp int64

	// spoolBytes is what this request has written into the spool so far:
	// every sample rewrites its series' whole key, so the request-wide
	// product is bounded here, not per series.
	spoolBytes := 0

TimeSeriesLoop:
	for len(b) > 0 {
		if b[0] != 0x0a { // repeated prometheus.TimeSeries timeseries = 1;
			if b, err = pb.Skip(b); err != nil {
				break TimeSeriesLoop
			}
			continue TimeSeriesLoop
		}

		if ts, b, err = pb.Bytes(b[1:]); err != nil {
			break TimeSeriesLoop
		}

		if metric, samplesOffset, err = metricBuffer.timeSeries(ctx, ts); err != nil {
			break TimeSeriesLoop
		}

		ts = ts[samplesOffset:]
		var seriesSamples int
		// the charge mirrors WriteGraphitePointTagged: the whole key
		// (name + every label) plus separators and fixed columns is
		// written per sample, so the budget must track all of it, not
		// just the name
		seriesSpoolBytes := len(metric) - 1 + promSpoolPointOverhead
		for i := range metric {
			seriesSpoolBytes += len(metric[i])
		}
	SamplesLoop:
		for len(ts) > 0 {
			if ts[0] != 0x12 { // repeated Sample samples = 2;
				if ts, err = pb.Skip(ts); err != nil {
					break TimeSeriesLoop
				}
				continue SamplesLoop
			}

			if sample, ts, err = pb.Bytes(ts[1:]); err != nil {
				break TimeSeriesLoop
			}

			// Counted before the NaN skip: a NaN sample is decoded work too,
			// and counting it stops a NaN-only series from walking the whole
			// body. Past the cap the series is refused with 400, like the
			// label budget, rather than parsed.
			seriesSamples++
			if seriesSamples > maxPromSamplesPerSeries {
				return fmt.Errorf("%w: %d samples in one time series, limit %d",
					errSampleBudget, seriesSamples, maxPromSamplesPerSeries)
			}
			spoolBytes += seriesSpoolBytes
			if spoolBytes > maxPromSpoolBytesPerRequest {
				return fmt.Errorf("%w: %d bytes of spool for one request, limit %d",
					errSpoolBudget, spoolBytes, maxPromSpoolBytesPerRequest)
			}

			timestamp = 0
			value = 0

			for len(sample) > 0 {
				switch sample[0] {
				case 0x09: // double value    = 1;
					if value, sample, err = pb.Double(sample[1:]); err != nil {
						break TimeSeriesLoop
					}
				case 0x10: // int64 timestamp = 2;
					if timestamp, sample, err = pb.Int64(sample[1:]); err != nil {
						break TimeSeriesLoop
					}
				default:
					if sample, err = pb.Skip(sample); err != nil {
						break TimeSeriesLoop
					}
				}
			}

			if math.IsNaN(value) {
				continue SamplesLoop
			}

			if rcv.isDropString("", writer.Now(), uint32(timestamp/1000), value) {
				continue
			}

			writer.WritePointTagged(metric, value, timestamp/1000)
		}
	}

	if err != nil {
		return err
	}

	writer.Flush()

	if samplesCount := writer.PointsWritten(); samplesCount > 0 {
		atomic.AddUint64(&rcv.stat.samplesReceived, uint64(samplesCount))
	}

	if writeErrors := writer.WriteErrors(); writeErrors > 0 {
		atomic.AddUint64(&rcv.stat.errors, uint64(writeErrors))
	}

	return nil
}

func (rcv *PrometheusRemoteWrite) unpackDefault(ctx context.Context, bufBody []byte) error {
	// The writer is created first to have the writer.now written at execution time, not after unmarshalling
	writer := RowBinary.NewWriter(ctx, rcv.writeChan)
	var req prompb.WriteRequest

	if err := proto.Unmarshal(bufBody, &req); err != nil {
		return err
	}

	series := req.GetTimeseries()
	spoolBytes := 0
	for i := 0; i < len(series); i++ {
		metric, err := tags.Prometheus(series[i].GetLabels())

		if err != nil {
			return err
		}

		samples := series[i].GetSamples()
		seriesSpoolBytes := len(metric) + promSpoolPointOverhead

		for j := 0; j < len(samples); j++ {
			if samples[j] == nil {
				continue
			}
			if math.IsNaN(samples[j].Value) {
				continue
			}
			spoolBytes += seriesSpoolBytes
			if spoolBytes > maxPromSpoolBytesPerRequest {
				return fmt.Errorf("%w: %d bytes of spool for one request, limit %d",
					errSpoolBudget, spoolBytes, maxPromSpoolBytesPerRequest)
			}
			if rcv.isDropString(metric, writer.Now(), uint32(samples[j].Timestamp/1000), samples[j].Value) {
				continue
			}

			writer.WritePoint(metric, samples[j].Value, samples[j].Timestamp/1000)
		}
	}

	writer.Flush()

	if samplesCount := writer.PointsWritten(); samplesCount > 0 {
		atomic.AddUint64(&rcv.stat.samplesReceived, uint64(samplesCount))
	}

	if writeErrors := writer.WriteErrors(); writeErrors > 0 {
		atomic.AddUint64(&rcv.stat.errors, uint64(writeErrors))
	}

	return nil
}

func (rcv *PrometheusRemoteWrite) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	// Take an in-flight slot before reading anything: the number of requests
	// pinning a write buffer and a decoded body is bounded by the gate, not by
	// the number of open connections.
	if !rcv.acquireInflight() {
		rcv.rejectOverloaded(w)
		return
	}
	defer rcv.releaseInflight()

	compressed, bodyStatus, err := readLimitedBody(w, r)
	if err != nil {
		http.Error(w, err.Error(), bodyStatus)
		return
	}

	// Check the claimed decoded length before allocating: a small body can
	// declare a decompression bomb far above maxSnappyDecodedSize, and snappy
	// allocates the declared length before it can reject the payload as
	// corrupt, so the check also keeps maxSnappyDecodedOverhead free.
	decodedLen, err := snappy.DecodedLen(compressed)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if !snappyDecodedLenAllowed(int64(decodedLen), int64(len(compressed))) {
		http.Error(w, "snappy decoded block is too large", http.StatusRequestEntityTooLarge)
		return
	}

	reqBuf, err := snappy.Decode(nil, compressed)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	err = rcv.unpackFast(r.Context(), reqBuf)
	if err != nil {
		if errors.Is(err, errLabelBudget) || errors.Is(err, errSampleBudget) || errors.Is(err, errSpoolBudget) {
			// one series carries more labels, or more samples, than it
			// may, or the request's samples would write more spool bytes
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
}

// Addr returns binded socket address. For bind port 0 in tests
func (rcv *PrometheusRemoteWrite) Addr() net.Addr {
	if rcv.listener == nil {
		return nil
	}
	return rcv.listener.Addr()
}

func (rcv *PrometheusRemoteWrite) Stat(send func(metric string, value float64)) {
	rcv.SendStat(send, "samplesReceived", "errors", "futureDropped", "pastDropped", "tooLongDropped", "blacklistRegexDropped", "rejected")
}

// Listen bind port. Receive messages and send to out channel
func (rcv *PrometheusRemoteWrite) Listen(addr *net.TCPAddr) error {
	return rcv.StartFunc(func() error {

		tcpListener, err := net.ListenTCP("tcp", addr)
		if err != nil {
			return err
		}

		s := &http.Server{
			Handler:        rcv,
			ReadTimeout:    10 * time.Second,
			WriteTimeout:   10 * time.Second,
			MaxHeaderBytes: 1 << 20,
		}

		rcv.Go(func(ctx context.Context) {
			<-ctx.Done()
			tcpListener.Close()
		})

		rcv.Go(func(ctx context.Context) {
			if err := s.Serve(tcpListener); err != nil {
				if ctx.Err() != nil {
					// shutting down: the listener was closed on purpose
					return
				}
				rcv.logger.Fatal("failed to serve", zap.Error(err))
			}

		})

		rcv.listener = tcpListener

		return nil
	})
}
