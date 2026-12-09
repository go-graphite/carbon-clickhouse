package uploader

import (
	"fmt"
	"sort"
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

	if ignored := ignoredOptions(&c); len(ignored) > 0 {
		logger.Warn("options ignored by this uploader type",
			zap.String("type", c.Type),
			zap.Strings("options", ignored),
		)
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

// ignoredOptions returns the sorted names of config options that are set (bool
// true, non-empty string/slice, non-nil *config.Duration) but not used by the
// uploader type c.Type. "Set" is checked after Parse(), which gives
// daily-prewrite a 1h default for index and tagged only.
func ignoredOptions(c *Config) []string {
	type option struct {
		name string
		set  bool
		// types lists the uploader types that use this option
		types []string
	}

	options := []option{
		{"zero-timestamp", c.ZeroTimestamp, []string{"points", "points-reverse", "tagged"}},
		{"disable-daily-index", c.DisableDailyIndex, []string{"index"}},
		{"daily-prewrite", c.DailyPrewrite != nil, []string{"index", "tagged"}},
		{"cache-ttl", c.CacheTTL != nil, []string{"index", "tagged", "tree", "series", "series-reverse"}},
		{"hash", c.Hash != "", []string{"index", "tagged"}},
		{"date", c.Date != "", []string{"tree", "index"}},
		{"ignored-patterns", len(c.IgnoredPatterns) > 0, []string{"points", "points-reverse"}},
		{"ignored-tagged-metrics", len(c.IgnoredTaggedMetrics) > 0, []string{"tagged"}},
	}

	var used []string
	for _, o := range options {
		if !o.set {
			continue
		}
		for _, t := range o.types {
			if t == c.Type {
				used = append(used, o.name)
				break
			}
		}
	}

	sort.Strings(used)

	var ignored []string
	for _, o := range options {
		if !o.set {
			continue
		}
		found := false
		for _, name := range used {
			if name == o.name {
				found = true
				break
			}
		}
		if !found {
			ignored = append(ignored, o.name)
		}
	}

	sort.Strings(ignored)
	return ignored
}
