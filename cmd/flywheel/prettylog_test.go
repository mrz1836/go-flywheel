package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"log/slog"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"testing"
	"testing/slogtest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// slogTo is a logger over the handler log selects for w.
func slogTo(w io.Writer, log LogConfig) *slog.Logger {
	return slog.New(newLogHandler(w, log, parseLevel(log.Level)))
}

// prettyLine splits a pretty line into its time, level, message and attributes.
var prettyLine = regexp.MustCompile(`^(\d\d:\d\d:\d\d\.\d{3} )?([A-Z]+[-+\d]*) +(.*?)(?:  (\S+=.*))?$`)

// parsePretty reads one uncolored line back, with its groups nested.
func parsePretty(t *testing.T, line string) map[string]any {
	t.Helper()
	m := prettyLine.FindStringSubmatch(line)
	require.NotNil(t, m, "%q", line)
	record := map[string]any{slog.LevelKey: m[2], slog.MessageKey: m[3]}
	if m[1] != "" {
		record[slog.TimeKey] = m[1]
	}
	if m[4] == "" {
		return record
	}
	for pair := range strings.SplitSeq(m[4], " ") {
		key, value, ok := strings.Cut(pair, "=")
		require.True(t, ok, "%q", line)
		at, path := record, strings.Split(key, ".")
		for _, group := range path[:len(path)-1] {
			if at[group] == nil {
				at[group] = map[string]any{}
			}
			at = at[group].(map[string]any)
		}
		at[path[len(path)-1]] = value
	}
	return record
}

func TestPrettyHandlerSlogtest(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	slogtest.Run(t, func(*testing.T) slog.Handler {
		buf.Reset()
		return newPrettyHandler(&buf, slog.LevelInfo)
	}, func(t *testing.T) map[string]any {
		return parsePretty(t, strings.TrimSuffix(buf.String(), "\n"))
	})
}

func TestPrettyHandlerLines(t *testing.T) {
	t.Parallel()
	at := time.Date(2026, 6, 22, 15, 4, 5, 6_000_000, time.UTC)
	record := func(at time.Time, level slog.Level, msg string, args ...any) slog.Record {
		r := slog.NewRecord(at, level, msg, 0)
		r.Add(args...)
		return r
	}
	for _, tc := range []struct {
		name   string
		record slog.Record
		want   string
	}{
		{
			"plain", record(at, slog.LevelInfo, "jobs: queue health", "ready", 3, "lag", 90*time.Second),
			"15:04:05.006 INFO  jobs: queue health  ready=3 lag=1m30s\n",
		},
		{"no attributes", record(at, slog.LevelWarn, "flywheel: x"), "15:04:05.006 WARN  flywheel: x\n"},
		{"no time", record(time.Time{}, slog.LevelError, "x"), "ERROR x\n"},
		{"level between two", record(time.Time{}, slog.LevelInfo+2, "x"), "INFO+2 x\n"},
		{
			"multi-line and quoted", record(time.Time{}, slog.LevelInfo, "a\nb\x1b[2J", "error", errors.New("one\ntwo"), "s", `a "b"`, "e", ""),
			`INFO  a\nb\x1b[2J  error="one\ntwo" s="a \"b\"" e=""` + "\n",
		},
		{
			"attributes named as the built-ins are", record(time.Time{}, slog.LevelInfo, "x", "msg", "m", "level", "l", "time", "t"),
			"INFO  x  msg=m level=l time=t\n",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			require.NoError(t, newPrettyHandler(&buf, slog.LevelInfo).Handle(context.Background(), tc.record))
			assert.Equal(t, tc.want, buf.String())
		})
	}
}

// TestPrettyHandlerDerivedAreIndependent proves a derived handler keeps its own
// attributes: not its sibling's, and not a later change to the caller's slice.
func TestPrettyHandlerDerivedAreIndependent(t *testing.T) {
	t.Parallel()
	var buf bytes.Buffer
	attrs := []slog.Attr{slog.Int("a", 1)}
	base := newPrettyHandler(&buf, slog.LevelInfo)
	one := slog.New(base.WithAttrs(attrs).WithGroup("g"))
	attrs[0] = slog.Int("a", 9)
	two := slog.New(base.WithGroup("").WithAttrs(nil))
	one.Info("one", "b", 2)
	two.Info("two", "b", 2)
	assert.Regexp(t, `^\S+ INFO  one  a=1 g\.b=2\n\S+ INFO  two  b=2\n$`, buf.String())
}

// writeCounter records each write, unguarded, so -race sees one the handler
// does not serialize.
type writeCounter struct{ lines []string }

func (w *writeCounter) Write(p []byte) (int, error) {
	w.lines = append(w.lines, string(p))
	return len(p), nil
}

func TestPrettyHandlerConcurrentWrites(t *testing.T) {
	t.Parallel()
	var out writeCounter
	logger := slog.New(newPrettyHandler(&out, slog.LevelInfo))
	var wg sync.WaitGroup
	for i := range 8 {
		derived := logger.With("worker", i)
		wg.Go(func() {
			for n := range 50 {
				derived.Info("line", "n", n)
			}
		})
	}
	wg.Wait()
	require.Len(t, out.lines, 400, "one write a record")
	for _, line := range out.lines {
		assert.Regexp(t, `^\S+ INFO  line  worker=\d n=\d+\n$`, line)
	}
}

func TestPrettyHandlerReturnsAWriteError(t *testing.T) {
	t.Parallel()
	h := newPrettyHandler(&failAfterWriter{}, slog.LevelInfo)
	require.Error(t, h.Handle(context.Background(), slog.NewRecord(time.Now(), slog.LevelInfo, "x", 0)))
}

// TestLogFormatOffTerminal proves an unset format is text anywhere but a
// terminal, as an unknown one is, and that pretty works there without color.
func TestLogFormatOffTerminal(t *testing.T) {
	t.Parallel()
	for format, want := range map[string]string{
		"":       `^time=\S+ level=INFO msg="jobs: x" n=1\n$`,
		"text":   `^time=\S+ level=INFO msg="jobs: x" n=1\n$`,
		"other":  `^time=\S+ level=INFO msg="jobs: x" n=1\n$`,
		"JSON":   `^\{"time":"[^"]+","level":"INFO","msg":"jobs: x","n":1\}\n$`,
		"pretty": `^\d\d:\d\d:\d\d\.\d{3} INFO  jobs: x  n=1\n$`,
	} {
		t.Run(strconv.Quote(format), func(t *testing.T) {
			t.Parallel()
			var buf bytes.Buffer
			logger := slogTo(&buf, LogConfig{Format: format, Level: "info"})
			logger.Debug("hidden")
			logger.Info("jobs: x", "n", 1)
			assert.Regexp(t, want, buf.String())
		})
	}
}

func TestLevelColor(t *testing.T) {
	t.Parallel()
	for level, want := range map[slog.Level]sgr{
		slog.LevelDebug: sgrFaint, slog.LevelInfo: sgrCyan, slog.LevelWarn: sgrYellow,
		slog.LevelError: sgrRed, slog.LevelError + 4: sgrRed,
	} {
		assert.Equal(t, want, levelColor(level), level)
	}
}
