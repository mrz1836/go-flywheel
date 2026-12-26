package core

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove a finalize stores what a worker returned when it
// holds a NUL or invalid UTF-8, which PostgreSQL refuses in text and in jsonb:
// one stray byte in a command's output must not cost the run its record and make
// the finished work repeat. SQLite would store either, and records the same
// replacement. The PostgreSQL mirror is finalize_nul_pg_test.go.

func TestFinalizeStoresTextWithNULs(t *testing.T) {
	t.Parallel()
	finalizeNULSuite(t, sqliteOpener)
}

// finalizeNULSuite finalizes attempts whose results hold what PostgreSQL cannot
// store, on a database open builds.
func finalizeNULSuite(t *testing.T, open dbOpener) {
	t.Helper()
	attempt := func(t *testing.T, result Result, work func() error) (*ledgerEnv, JobRunView) {
		t.Helper()
		e := newLedgerEnv(t, open, func(context.Context, *ledgerEnv, *Job[ledgerArgs]) (Result, error) {
			return result, work()
		}, InsertOpts{})
		e.run(t)
		return e, e.onlyRun(t)
	}
	succeed := func() error { return nil }

	t.Run("output", func(t *testing.T) {
		t.Parallel()
		_, run := attempt(t, Result{Output: map[string]any{
			"stdout\x00": "a\x00b",
			"literal":    `a\u0000b`,
			"nested":     []any{map[string]any{"k": "\x00"}},
			"raw":        json.RawMessage("\"\\u0000 and \xff\""),
			"surrogate":  json.RawMessage(`"\ud83d and \ud83d\ude00"`),
		}}, succeed)
		assert.Equal(t, string(OutcomeSuccess), run.Outcome)
		var got map[string]any
		require.NoError(t, json.Unmarshal(run.Output, &got))
		assert.Equal(t, map[string]any{
			"stdout\uFFFD": "a\uFFFDb",
			"literal":      `a\u0000b`,
			"nested":       []any{map[string]any{"k": "\uFFFD"}},
			"raw":          "\uFFFD and \uFFFD",
			"surrogate":    "\uFFFD and \U0001F600",
		}, got)
	})

	t.Run("error message", func(t *testing.T) {
		t.Parallel()
		e, run := attempt(t, Result{}, func() error { return errors.New("read \x00 and \xff\xfe") })
		assert.Equal(t, string(OutcomeError), run.Outcome)
		require.NotNil(t, run.Error)
		assert.Equal(t, "read \uFFFD and \uFFFD", *run.Error)
		var payload map[string]any
		require.NoError(t, json.Unmarshal(loadRun(t, e.db, run.ID).ErrorPayload, &payload))
		assert.Equal(t, map[string]any{"message": *run.Error}, payload, "a replaced byte is not a cut")
	})

	t.Run("panic", func(t *testing.T) {
		t.Parallel()
		_, run := attempt(t, Result{}, func() error { panic("bad \x00 frame") })
		require.NotNil(t, run.Error)
		assert.Equal(t, "jobs: worker panicked: bad \uFFFD frame", *run.Error)
	})

	t.Run("follow-up and continuations", func(t *testing.T) {
		t.Parallel()
		e, run := attempt(t, Result{
			FollowUps: []FollowUp{{
				Kind: "child", Queue: "children", Parent: true,
				Args: json.RawMessage(`{"line":"a\u0000b\udc00"}`), Metadata: map[string]any{"from": "x\x00"},
				OnEnd: []Continuation{{On: EndAny, Kind: "receipt", Args: json.RawMessage(`{"line":"d\u0000"}`)}},
			}},
			OnChildrenEnd: []Continuation{{On: EndAny, Kind: "finalize", Args: json.RawMessage(`{"line":"c\u0000"}`)}},
		}, succeed)
		require.Equal(t, string(OutcomeSuccess), run.Outcome)
		children := loadJobs(t, e.db, "kind = $1", "child")
		require.Len(t, children, 1)
		assert.JSONEq(t, `{"line":"a\ufffdb\ufffd"}`, string(children[0].Args))
		assert.JSONEq(t, `{"from":"x\ufffd"}`, string(children[0].Metadata))
		own, err := onEndOf(children[0].OnEnd)
		require.NoError(t, err)
		assert.JSONEq(t, `{"line":"d\ufffd"}`, string(own.Own[0].Args))
		list, err := childrenEndOf(jobRowByID(t, e.db, e.jobID).OnChildrenEnd)
		require.NoError(t, err)
		assert.JSONEq(t, `{"line":"c\ufffd"}`, string(list.Next[0].Args))
	})

	t.Run("follow-up unique key", func(t *testing.T) {
		t.Parallel()
		// Replacing bytes could make two keys one and drop a child, so a key is
		// never changed: PostgreSQL, which cannot store it, refuses the result.
		e, run := attempt(t, Result{FollowUps: []FollowUp{{Kind: "child", UniqueKey: "k\x00"}}}, succeed)
		if dialectOf(e.db) == DialectSQLite {
			assert.Equal(t, string(OutcomeSuccess), run.Outcome)
			return
		}
		assert.Equal(t, string(StateDiscarded), run.JobState)
		require.NotNil(t, run.Error)
		assert.Contains(t, *run.Error, "unique key")
	})
}

func TestStorableJSON(t *testing.T) {
	t.Parallel()
	for in, want := range map[string]string{
		`{"a":"b"}`:              `{"a":"b"}`,
		`"\u0000"`:               `"\ufffd"`,
		`"\\u0000"`:              `"\\u0000"`,
		`"\\\u0000"`:             `"\\\ufffd"`,
		`"\\\\u0000"`:            `"\\\\u0000"`,
		`"\u0000\u0000"`:         `"\ufffd\ufffd"`,
		`"\\u0000\u0000"`:        `"\\u0000\ufffd"`,
		`{"\u0000":"\u00000"}`:   `{"\ufffd":"\ufffd0"}`,
		"\"\xff\"":               "\"\uFFFD\"",
		"\"\xff \\u0000 \\\\u\"": "\"\uFFFD \\ufffd \\\\u\"",
	} {
		b := []byte(in)
		assert.Equal(t, want, string(storableJSON(b)), "from %s", in)
		assert.Equal(t, in, string(b), "the caller's bytes are left alone")
	}

	for in, want := range map[string]string{
		`"\ud83d\ude00"`:        `"\ud83d\ude00"`,
		`"\uD83D\uDE00"`:        `"\uD83D\uDE00"`,
		`"\\ud83d"`:             `"\\ud83d"`,
		`"\ud83d"`:              `"\ufffd"`,
		`"\uDE00x"`:             `"\ufffdx"`,
		`"\ud83d\u0041"`:        `"\ufffd\u0041"`,
		`"\ud83d\\ude00"`:       `"\ufffd\\ude00"`,
		`"\ud83d\ud83d\ude00"`:  `"\ufffd\ud83d\ude00"`,
		`"\ud83d\u0000"`:        `"\ufffd\ufffd"`,
		`{"\ud83d":"\n\ud7ff"}`: `{"\ufffd":"\n\ud7ff"}`,
	} {
		assert.Equal(t, want, string(storableJSON([]byte(in))), "from %s", in)
	}

	clean := []byte(`{"text":"` + strings.Repeat("x", 4096) + `"}`)
	assert.Same(t, &clean[0], &storableJSON(clean)[0], "a clean value is not copied")
}

// TestRunErrorFieldsCapsAReplacedMessage proves the cap holds on what is stored:
// a replacement is longer than the byte it replaces.
func TestRunErrorFieldsCapsAReplacedMessage(t *testing.T) {
	t.Parallel()
	message, payload, err := runErrorFields(strings.Repeat("\x00", maxErrorMessage), "stack \x00")
	require.NoError(t, err)
	assert.LessOrEqual(t, len(message), maxErrorMessage)
	assert.Equal(t, strings.Repeat("\uFFFD", maxErrorMessage/len("\uFFFD")), message)
	var fields map[string]any
	require.NoError(t, json.Unmarshal(payload, &fields))
	assert.Equal(t, true, fields["truncated"])
	assert.Equal(t, "stack \uFFFD", fields["stack"])
}

func TestRunLogsAndProgressStoreTextWithNULs(t *testing.T) {
	t.Parallel()
	logsAndProgressNULSuite(t, sqliteOpener)
}

// logsAndProgressNULSuite writes a captured line and a progress report holding a
// NUL through the writes a heartbeat makes. One such line would otherwise be
// refused on every flush, and take the attempt's other lines with it.
func logsAndProgressNULSuite(t *testing.T, open dbOpener) {
	t.Helper()
	ctx := context.Background()
	db := open(t)
	d := driverForTest(t, db)
	r := hotPathRunner(t, db, d)
	raw, runID := seedLeasedJob(t, db, d, time.Now())

	buf := newRunLogBuffer(ctx, RunLogCapture{}, raw.ID, runID)
	logger := slog.New(newRunLogHandler(slog.DiscardHandler, buf))
	logger.Info("read \x00 \xff", "k\x00", "v\x00", "raw", json.RawMessage(`"\ud83d"`))
	logger.Info("the next line")
	buf.flush(ctx, db, slog.Default(), true)
	lines, err := ListRunLogs(ctx, db, runID, ListRunLogsParams{})
	require.NoError(t, err)
	require.Len(t, lines, 2, "a stray byte loses no line")
	assert.Equal(t, "read \uFFFD \uFFFD", lines[0].Message)
	assert.JSONEq(t, `{"k\ufffd":"v\ufffd","raw":"\ufffd"}`, string(lines[0].Attrs))

	sink := newProgressSink()
	sink.set(normalizeProgress(RunProgress{Message: "at \x00", Counters: map[string]int64{"rows\x00": 3}}))
	r.writeProgress(ctx, raw, runID, sink, time.Now())
	got := decodeProgress(loadRun(t, db, runID).Progress)
	require.NotNil(t, got)
	assert.Equal(t, RunProgress{Message: "at \uFFFD", Counters: map[string]int64{"rows\uFFFD": 3}}, *got)
}
