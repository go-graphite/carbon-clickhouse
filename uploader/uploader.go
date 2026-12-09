package uploader

import (
	"fmt"
	"time"

	"github.com/lomik/zapwriter"
	"go.uber.org/zap"
)

type Uploader interface {
	Start() error
	Stop()
	Stat(send func(metric string, value float64))
	Enqueue(filename string)
}

type UploaderWithReset interface {
	Reset()
}

// New creates an uploader for the directory path. onFinished, if not nil, is
// called with the base name of a spool file (e.g. "default.123" or
// "default.123.lz4") after the upload succeeded and the file was marked
// finished.
func New(path string, name string, config *Config, onFinished func(name string)) (Uploader, error) {
	c := *config

	if c.Threads < 1 {
		c.Threads = 1
	}

	logger := zapwriter.Logger("upload").With(zap.String("name", name))
	u := &Base{
		path:       path,
		name:       name,
		queue:      make(chan string, 1024),
		inQueue:    make(map[string]bool),
		logger:     logger,
		config:     &c,
		backoff:    newBackoff(time.Second, 60*time.Second),
		onFinished: onFinished,
	}

	if c.Type != "points" && c.Type != "points-reverse" && len(c.IgnoredPatterns) > 0 {
		logger.Warn(fmt.Sprintf("IgnoredPatterns are supported for points and points-reverse only, not for %s", c.Type))
	}

	if c.Type != "tagged" && len(c.IgnoredTaggedMetrics) > 0 {
		logger.Warn(fmt.Sprintf("IgnoredTaggedMetrics are supported for tagged only, not for %s", c.Type))
	}

	var res Uploader

	switch c.Type {
	case "points":
		res = NewPoints(u, false)
	case "tree":
		res = NewTree(u)
	case "points-reverse":
		res = NewPoints(u, true)
	case "series":
		res = NewSeries(u, false)
	case "series-reverse":
		res = NewSeries(u, true)
	case "tagged":
		res = NewTagged(u)
	case "index":
		res = NewIndex(u)
	default:
		return nil, fmt.Errorf("unknown uploader type %#v", c.Type)
	}

	return res, nil
}
