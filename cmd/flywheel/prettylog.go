package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"
)

// prettyHandler is the slog.Handler behind log.format: pretty. It writes one
// line a record, for a person reading a terminal:
//
//	15:04:05.000 INFO  jobs: queue health  ready=3 inflight=1
//
// The attributes are slog.TextHandler's own, so their quoting, groups and
// values are what log.format: text prints. A message's control characters are
// escaped, so every record stays on one line. The time is left out of a record
// that has none.
type prettyHandler struct {
	level  slog.Leveler
	screen screen
	// attrs builds the TextHandler for one record's attributes, with every
	// WithAttrs and WithGroup so far applied.
	attrs func(io.Writer) slog.Handler
	// mu guards w across the handlers derived from one another.
	mu *sync.Mutex
	w  io.Writer
}

// newPrettyHandler returns a prettyHandler that writes the records at or above
// level to w, in color when w is a terminal that takes it.
func newPrettyHandler(w io.Writer, level slog.Leveler) *prettyHandler {
	return &prettyHandler{
		level:  level,
		screen: screenFor(w),
		attrs:  func(buf io.Writer) slog.Handler { return slog.NewTextHandler(buf, nil) },
		mu:     new(sync.Mutex),
		w:      w,
	}
}

// Enabled reports whether level is one the handler writes.
func (h *prettyHandler) Enabled(_ context.Context, level slog.Level) bool {
	return level >= h.level.Level()
}

// WithAttrs returns a handler that adds attrs to every record.
func (h *prettyHandler) WithAttrs(attrs []slog.Attr) slog.Handler {
	if len(attrs) == 0 {
		return h
	}
	attrs = slices.Clone(attrs)
	return h.derive(func(inner slog.Handler) slog.Handler { return inner.WithAttrs(attrs) })
}

// WithGroup returns a handler that qualifies the attributes added after it with
// name.
func (h *prettyHandler) WithGroup(name string) slog.Handler {
	if name == "" {
		return h
	}
	return h.derive(func(inner slog.Handler) slog.Handler { return inner.WithGroup(name) })
}

// derive returns a copy of h whose attribute handler has wrap applied.
func (h *prettyHandler) derive(wrap func(slog.Handler) slog.Handler) *prettyHandler {
	derived, outer := *h, h.attrs
	derived.attrs = func(w io.Writer) slog.Handler { return wrap(outer(w)) }
	return &derived
}

// emptyRecord is what TextHandler writes ahead of the attributes of a record
// with no time and no message, at info.
const emptyRecord = `level=INFO msg=""`

// Handle writes r as one line, in one write.
func (h *prettyHandler) Handle(ctx context.Context, r slog.Record) error {
	bare := slog.NewRecord(time.Time{}, slog.LevelInfo, "", 0)
	r.Attrs(func(a slog.Attr) bool {
		bare.AddAttrs(a)
		return true
	})
	var attrs bytes.Buffer
	if err := h.attrs(&attrs).Handle(ctx, bare); err != nil {
		return err
	}

	var line bytes.Buffer
	if !r.Time.IsZero() {
		line.WriteString(h.screen.paint(sgrFaint, r.Time.Format("15:04:05.000")) + " ")
	}
	line.WriteString(h.screen.paint(levelColor(r.Level), fmt.Sprintf("%-5s", r.Level)))
	line.WriteString(" " + h.screen.paint(sgrBold, printable(r.Message)))
	if text := bytes.TrimPrefix(attrs.Bytes(), []byte(emptyRecord)); len(text) > 1 {
		line.WriteByte(' ')
		line.Write(text)
	} else {
		line.WriteByte('\n')
	}

	h.mu.Lock()
	defer h.mu.Unlock()
	_, err := h.w.Write(line.Bytes())
	return err
}

// levelColor is the color of a log level, whose name is always printed.
func levelColor(level slog.Level) sgr {
	switch {
	case level >= slog.LevelError:
		return sgrRed
	case level >= slog.LevelWarn:
		return sgrYellow
	case level >= slog.LevelInfo:
		return sgrCyan
	}
	return sgrFaint
}
