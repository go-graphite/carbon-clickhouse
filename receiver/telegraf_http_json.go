package receiver

import (
	"bytes"
	"context"
	"errors"
	"io/ioutil"
	"math"
	"net"
	"net/http"
	"sort"
	"sync/atomic"
	"time"

	json "github.com/json-iterator/go"
	"github.com/lomik/carbon-clickhouse/helper/RowBinary"
	"github.com/lomik/carbon-clickhouse/helper/escape"
	"github.com/msaf1980/go-stringutils"
	"go.uber.org/zap"
)

const (
	// maxTelegrafBodyBytes caps the request body read by ServeHTTP; larger
	// bodies answer 413 before anything is decoded.
	maxTelegrafBodyBytes = 64 << 20
	// maxTelegrafName mirrors the gRPC receiver's name cap
	// (receiver/grpc.go:110).
	maxTelegrafName = 16384
	// maxTelegrafMetrics caps the metric count of one request. It sits well
	// above telegraf's default metric_batch_size of 1000.
	maxTelegrafMetrics = 10000
	// maxTelegrafTags caps the tag count of one metric.
	maxTelegrafTags = 1000
	// maxTelegrafFields caps the field count of one metric.
	maxTelegrafFields = 10000
	// maxTelegrafSerializedBytes bounds the total number of assembled name
	// bytes one request may produce, so per-request work stays proportional
	// to this budget instead of to fields x escaped tags. 64 MiB (the body cap) leaves room
	// for a realistic 1000-metric batch with verbose container tags while
	// still bounding hostile tag-amplification. (An 8 MiB budget was tried
	// and rejected a realistic 1000-metric batch mid-way.)
	maxTelegrafSerializedBytes = 64 << 20
)

// errTelegrafMalformed is returned by process when a request violates the
// per-metric structural caps (name length, tag or field count); ServeHTTP
// answers it with 400.
var errTelegrafMalformed = errors.New("telegraf payload violates the receiver's structural bounds (metric name, tags or fields)")

// errTelegrafPayloadTooLarge is returned by process when a request cannot be
// assembled within the per-request budget; ServeHTTP answers it with 413.
var errTelegrafPayloadTooLarge = errors.New("telegraf payload exceeds the receiver's assembly budget")

type TelegrafHttpMetric struct {
	Name      string                 `json:"name"`
	Timestamp int64                  `json:"timestamp"`
	Fields    map[string]interface{} `json:"fields"`
	Tags      map[string]string      `json:"tags"`
}

type TelegrafHttpPayload struct {
	Metrics []TelegrafHttpMetric `json:"metrics"`
}

type TelegrafHttpJson struct {
	Base
	listener *net.TCPListener
}

func TelegrafEncodeTags(tags map[string]string) string {
	if len(tags) < 1 {
		return ""
	}

	if len(tags) == 1 {
		var res bytes.Buffer
		for k, v := range tags {
			res.WriteString(escape.Query(k))
			res.WriteByte('=')
			res.WriteString(escape.Query(v))
			return res.String()
		}
	}

	keys := make([]string, 0, len(tags))
	for k := range tags {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var res bytes.Buffer
	for i := 0; i < len(keys); i++ {
		if i > 0 {
			res.WriteByte('&')
		}

		// `name` is reserved for metric, replace it as tag name
		key := keys[i]
		if key == "name" {
			key = "_name"
		}

		res.WriteString(escape.Query(key))
		res.WriteByte('=')
		res.WriteString(escape.Query(tags[keys[i]]))
	}
	return res.String()
}

func (rcv *TelegrafHttpJson) process(ctx context.Context, body []byte) (err error) {
	var data TelegrafHttpPayload
	err = json.Unmarshal(body, &data)
	if err != nil {
		return
	}

	if len(data.Metrics) > maxTelegrafMetrics {
		atomic.AddUint64(&rcv.stat.tooLongDropped, 1)
		return errTelegrafMalformed
	}

	writer := RowBinary.NewWriter(ctx, rcv.writeChan)

	var prefix, sb stringutils.Builder
	serialized := 0

metricsLoop:
	for i := 0; i < len(data.Metrics); i++ {
		m := data.Metrics[i]

		if len(m.Name) > maxTelegrafName || len(m.Tags) > maxTelegrafTags || len(m.Fields) > maxTelegrafFields {
			atomic.AddUint64(&rcv.stat.tooLongDropped, 1)
			err = errTelegrafMalformed
			break metricsLoop
		}

		// Escape the metric name and the tag string once per metric: the field
		// loop below only copies them, so its cost is per field instead of per
		// field times the size of the tags.
		prefix.Reset()
		escape.PathTo(m.Name, &prefix)
		metricName := prefix.String()

		tags := TelegrafEncodeTags(m.Tags)

		for f, vi := range m.Fields {
			v, ok := vi.(float64)
			if !ok {
				vb, ok := vi.(bool)
				if !ok {
					continue
				}
				if vb {
					v = 1
				} else {
					v = 0
				}
			}

			if math.IsNaN(v) {
				continue
			}

			sb.Reset()
			sb.WriteString(metricName)

			if f != "value" {
				// Escaping never shortens a key, so a raw key above the
				// writer's per-point bound can only produce a doomed point:
				// reject it before escape.PathTo allocates up to 3x its size.
				if len(f) > RowBinary.WriteBufferSize-50 {
					atomic.AddUint64(&rcv.stat.tooLongDropped, 1)
					err = errTelegrafPayloadTooLarge
					break metricsLoop
				}
				sb.WriteString(rcv.concatCharacter)
				escape.PathTo(f, &sb)
			}

			// Charge the assembled length before the tag copy and the name
			// allocation are paid. A name longer than the RowBinary write
			// buffer would be dropped by the writer anyway
			// (helper/RowBinary/writer.go:79), and the request budget keeps the
			// total assembly cost proportional to the budget rather than to
			// fields x escaped tags.
			cost := sb.Len() + 1 + len(tags)
			serialized += cost
			if cost > RowBinary.WriteBufferSize-50 || serialized > maxTelegrafSerializedBytes {
				atomic.AddUint64(&rcv.stat.tooLongDropped, 1)
				err = errTelegrafPayloadTooLarge
				break metricsLoop
			}

			sb.WriteByte('?')
			sb.WriteString(tags)

			name := sb.String()
			if rcv.isDropString(name, writer.Now(), uint32(m.Timestamp), v) {
				continue metricsLoop
			}
			writer.WritePoint(name, v, m.Timestamp)
		}
	}

	writer.Flush()
	if samplesCount := writer.PointsWritten(); samplesCount > 0 {
		atomic.AddUint64(&rcv.stat.samplesReceived, uint64(samplesCount))
	}

	if writeErrors := writer.WriteErrors(); writeErrors > 0 {
		atomic.AddUint64(&rcv.stat.errors, uint64(writeErrors))
	}

	return
}

func (rcv *TelegrafHttpJson) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	body, err := ioutil.ReadAll(http.MaxBytesReader(w, r.Body, maxTelegrafBodyBytes))
	if err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
		return
	}
	if err = rcv.process(r.Context(), body); err != nil {
		if errors.Is(err, errTelegrafMalformed) {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if errors.Is(err, errTelegrafPayloadTooLarge) {
			http.Error(w, err.Error(), http.StatusRequestEntityTooLarge)
			return
		}
		http.Error(w, err.Error(), http.StatusInternalServerError)
	}
}

// Addr returns binded socket address. For bind port 0 in tests
func (rcv *TelegrafHttpJson) Addr() net.Addr {
	if rcv.listener == nil {
		return nil
	}
	return rcv.listener.Addr()
}

func (rcv *TelegrafHttpJson) Stat(send func(metric string, value float64)) {
	rcv.SendStat(send, "samplesReceived", "errors", "futureDropped", "pastDropped", "tooLongDropped", "blacklistRegexDropped")
}

// Listen bind port. Receive messages and send to out channel
func (rcv *TelegrafHttpJson) Listen(addr *net.TCPAddr) error {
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
				rcv.logger.Fatal("failed to serve", zap.Error(err))
			}

		})

		rcv.listener = tcpListener

		return nil
	})
}
