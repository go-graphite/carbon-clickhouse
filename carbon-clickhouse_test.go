package main

import (
	"bytes"
	"strings"
	"testing"

	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"

	"github.com/stretchr/testify/assert"
)

// warnCapture builds a real logger that only lets warn and above through and
// keeps the encoded entries, so a test can tell a warn apart from an info and
// count emissions.
func warnCapture() (*zap.Logger, *bytes.Buffer) {
	buf := new(bytes.Buffer)
	core := zapcore.NewCore(
		zapcore.NewJSONEncoder(zap.NewProductionEncoderConfig()),
		zapcore.AddSync(buf),
		zapcore.WarnLevel,
	)
	return zap.New(core), buf
}

// TestLogConfigWarnings pins that the warnings collected while parsing the
// config (insecure-skip-verify and friends) are emitted through the logger
// installed by zapwriter.ApplyConfig, exactly once, at warn level, together
// with the setting that produced them. Before this they were logged during the
// parse, when the logger is still a nop sink.
func TestLogConfigWarnings(t *testing.T) {
	logger, buf := warnCapture()

	warns := []string{
		`upload "graphite": InsecureSkipVerify is set to true, it's not recommended to use that in production`,
	}

	logConfigWarnings(logger, warns)

	out := buf.String()
	assert.Contains(t, out, `"level":"warn"`)
	assert.Equal(t, 1, strings.Count(out, `"msg"`), "one warn entry for the whole set, not one per warning")
	assert.Contains(t, out, "InsecureSkipVerify is set to true")
	assert.Contains(t, out, `upload \"graphite\"`)
}

func TestLogConfigWarningsNothingToReport(t *testing.T) {
	logger, buf := warnCapture()

	logConfigWarnings(logger, nil)

	assert.Empty(t, buf.String(), "a config without insecure options must stay silent")
}

// TestCheckConfigReport pins that -check-config, which returns before a logger
// exists, still surfaces the warnings and reports how many there were.
func TestCheckConfigReport(t *testing.T) {
	t.Run("Warnings", func(t *testing.T) {
		buf := new(bytes.Buffer)

		checkConfigReport(buf, []string{
			`upload "graphite": InsecureSkipVerify is set to true, it's not recommended to use that in production`,
			`upload "graphite_tree": InsecureSkipVerify is set to true, it's not recommended to use that in production`,
		})

		out := buf.String()
		assert.Contains(t, out, `warning: upload "graphite": InsecureSkipVerify is set to true`)
		assert.Contains(t, out, `warning: upload "graphite_tree":`)
		assert.Contains(t, out, "2 warning(s)")
	})

	t.Run("NoWarnings", func(t *testing.T) {
		buf := new(bytes.Buffer)

		checkConfigReport(buf, nil)

		assert.Contains(t, buf.String(), "0 warning(s)")
	})
}
