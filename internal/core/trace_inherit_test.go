package core

import (
	"context"
	"encoding/json"
	"maps"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/models"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
)

// W3C trace context values the inheritance tests stamp on jobs.
const (
	testTraceParent      = "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	testTraceState       = "vendor=opaque"
	testChildTraceParent = "00-0af7651916cd43dd8448eb211c80319c-b7ad6b7169203331-01"
	testHookTraceParent  = "00-1e2f3a4b5c6d7e8f90a1b2c3d4e5f607-1a2b3c4d5e6f7081-01"
)

// traceRunner builds a single-slot Runner over db whose follow-ups and barrier
// continuations take client's options, with a one-millisecond retry backoff so a
// retried attempt is due at once.
func traceRunner(t *testing.T, db *gorm.DB, reg *Registry, client *Client) *Runner {
	t.Helper()
	r, err := NewRunner(RunnerConfig{
		DB:               execOf(db),
		Driver:           driverForTest(t, db),
		Registry:         reg,
		Client:           client,
		Queues:           []string{"default"},
		ExecutorClass:    "local",
		ClaimAnyClass:    true,
		Concurrency:      1,
		PollInterval:     2 * time.Millisecond,
		RetryBackoffBase: time.Millisecond,
		MaxRetryBackoff:  time.Millisecond,
	})
	require.NoError(t, err)
	return r
}

// enqueueTraced enqueues a job of kind whose metadata is meta, under requestID.
func enqueueTraced(t *testing.T, db *gorm.DB, kind, requestID string, meta map[string]any) string {
	t.Helper()
	id, err := Enqueue(context.Background(), NewClient(execOf(db)), kind, []byte(`{}`), InsertOpts{
		RequestID: requestID, Metadata: meta,
	})
	require.NoError(t, err)
	return id
}

// followUpInheritsTraceContextCase runs a job carrying a trace context that
// returns four follow-ups: one with no metadata, one that sets its own
// traceparent, one with an unrelated key, and one the Runner's hook stamps with
// a traceparent. The first and third inherit the finishing job's pair; the
// second and fourth keep the traceparent they were given and inherit neither
// key, since the two travel together.
func followUpInheritsTraceContextCase(t *testing.T, db *gorm.DB) {
	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: "trace.parent", fn: func(context.Context, *Job[json.RawMessage]) (Result, error) {
		return Result{FollowUps: []FollowUp{
			{Kind: "trace.child"},
			{Kind: "trace.own", Metadata: map[string]any{"traceparent": testChildTraceParent}},
			{Kind: "trace.tenant", Metadata: map[string]any{"tenant": "t1"}},
			{Kind: "trace.hooked"},
		}}, nil
	}})
	for _, kind := range []string{"trace.child", "trace.own", "trace.tenant", "trace.hooked"} {
		Register(reg, stampTestWorker{kind: kind})
	}
	hook := func(_ context.Context, in InsertInfo) map[string]any {
		if in.Kind == "trace.hooked" {
			return map[string]any{"traceparent": testHookTraceParent}
		}
		return nil
	}
	client := NewClientWithOptions(execOf(db), ClientOpts{InsertHook: hook})
	enqueueTraced(t, db, "trace.parent", "req-trace", map[string]any{
		"traceparent": testTraceParent, "tracestate": testTraceState, "tenant": "parent-only",
	})
	require.NoError(t, drainWithin(traceRunner(t, db, reg, client)))

	inherited := `{"request_id":"req-trace","traceparent":"` + testTraceParent + `","tracestate":"` + testTraceState + `"}`
	assert.JSONEq(t, inherited, string(jobRowOfKind(t, db, "trace.child").Metadata),
		"a follow-up with no metadata inherits the pair, and nothing else of its parent's")
	assert.JSONEq(t, `{"request_id":"req-trace","traceparent":"`+testChildTraceParent+`"}`,
		string(jobRowOfKind(t, db, "trace.own").Metadata), "its own traceparent wins, and no tracestate is inherited beside it")
	assert.JSONEq(t,
		`{"request_id":"req-trace","tenant":"t1","traceparent":"`+testTraceParent+`","tracestate":"`+testTraceState+`"}`,
		string(jobRowOfKind(t, db, "trace.tenant").Metadata), "an unrelated key of its own leaves the pair inherited")
	assert.JSONEq(t, `{"request_id":"req-trace","traceparent":"`+testHookTraceParent+`"}`,
		string(jobRowOfKind(t, db, "trace.hooked").Metadata), "the hook's traceparent wins over the inherited pair")
}

// barrierContinuationInheritsTraceContextCase runs a job that declares a
// barrier over one child carrying a trace context of its own: the continuation
// the child's finalize fires inherits the child's pair, the finishing job's,
// not the spawning job's.
func barrierContinuationInheritsTraceContextCase(t *testing.T, db *gorm.DB) {
	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: "trace.spawner", fn: func(context.Context, *Job[json.RawMessage]) (Result, error) {
		return Result{
			FollowUps: []FollowUp{{Kind: "trace.member", Parent: true, Metadata: map[string]any{
				"traceparent": testChildTraceParent, "tracestate": "member=1",
			}}},
			Barrier: &Barrier{Kind: "trace.cont"},
		}, nil
	}})
	Register(reg, stampTestWorker{kind: "trace.member"})
	Register(reg, stampTestWorker{kind: "trace.cont"})
	enqueueTraced(t, db, "trace.spawner", "req-barrier", map[string]any{
		"traceparent": testTraceParent, "tracestate": testTraceState,
	})
	require.NoError(t, drainWithin(traceRunner(t, db, reg, nil)))

	cont := jobRowOfKind(t, db, "trace.cont")
	assert.Equal(t, string(StateSucceeded), cont.State)
	assert.JSONEq(t, `{"request_id":"req-barrier","traceparent":"`+testChildTraceParent+`","tracestate":"member=1"}`,
		string(cont.Metadata), "the continuation inherits the finishing child's trace context")
}

// TestFollowUpInheritsTraceContext proves a finalize's follow-ups carry the
// finishing job's traceparent and tracestate, as they carry its request id,
// unless the follow-up's own metadata or the Runner's hook sets either key.
func TestFollowUpInheritsTraceContext(t *testing.T) {
	t.Parallel()
	followUpInheritsTraceContextCase(t, newDB(t))
}

// TestBarrierContinuationInheritsTraceContext proves the continuation a
// child's finalize fires carries that child's trace context.
func TestBarrierContinuationInheritsTraceContext(t *testing.T) {
	t.Parallel()
	barrierContinuationInheritsTraceContextCase(t, newDB(t))
}

// sizedPad returns a pad value that makes keys plus "pad" marshal to exactly
// target bytes.
func sizedPad(t *testing.T, target int, keys map[string]any) string {
	t.Helper()
	m := maps.Clone(keys)
	m["pad"] = ""
	b, err := json.Marshal(m)
	require.NoError(t, err)
	n := target - len(b)
	require.Positive(t, n, "the keys alone already reach the target")
	return strings.Repeat("x", n)
}

// TestInheritedTraceContextNeverFailsAFollowUp proves the inherited keys count
// toward MaxMetadataBytes without ever failing the finalize that inserts the
// follow-up: a follow-up they would push past the limit is inserted without
// them, and a value that is not a string of 1 to 512 bytes is not inherited.
func TestInheritedTraceContextNeverFailsAFollowUp(t *testing.T) {
	t.Parallel()

	// run enqueues a parent carrying parentMeta whose worker returns one
	// follow-up of kind "trace.sized" carrying childMeta, drains it, and returns
	// the follow-up's metadata. The parent must succeed: an inherited key never
	// fails its finalize.
	run := func(t *testing.T, parentMeta, childMeta map[string]any) string {
		t.Helper()
		db := newDB(t)
		reg := NewRegistry()
		Register(reg, stampTestWorker{kind: "trace.sizer", fn: func(context.Context, *Job[json.RawMessage]) (Result, error) {
			return Result{FollowUps: []FollowUp{{Kind: "trace.sized", Metadata: childMeta}}}, nil
		}})
		Register(reg, stampTestWorker{kind: "trace.sized"})
		parentID := enqueueTraced(t, db, "trace.sizer", "req-size", parentMeta)
		require.NoError(t, drainWithin(traceRunner(t, db, reg, nil)))
		require.Equal(t, string(StateSucceeded), jobRowByID(t, db, parentID).State, "the finalize never fails")
		return string(jobRowOfKind(t, db, "trace.sized").Metadata)
	}
	pair := map[string]any{"traceparent": testTraceParent, "tracestate": testTraceState}
	withPair := func(extra map[string]any) map[string]any {
		out := maps.Clone(pair)
		maps.Copy(out, extra)
		return out
	}

	t.Run("fits_at_the_limit", func(t *testing.T) {
		t.Parallel()
		pad := sizedPad(t, MaxMetadataBytes, withPair(map[string]any{"request_id": "req-size"}))
		keys, padLen := withoutPad(t, run(t, pair, map[string]any{"pad": pad}))
		assert.Equal(t, len(pad), padLen, "the follow-up keeps its own pad")
		assert.Equal(t, withPair(map[string]any{"request_id": "req-size"}), keys,
			"a pair that brings the object exactly to the limit is inherited")
	})

	t.Run("one_byte_over_drops_the_pair", func(t *testing.T) {
		t.Parallel()
		pad := sizedPad(t, MaxMetadataBytes+1, withPair(map[string]any{"request_id": "req-size"}))
		keys, padLen := withoutPad(t, run(t, pair, map[string]any{"pad": pad}))
		assert.Equal(t, len(pad), padLen, "the follow-up keeps its own pad")
		assert.Equal(t, map[string]any{"request_id": "req-size"}, keys,
			"the follow-up is inserted with its own keys alone")
	})

	t.Run("values_that_are_not_inherited", func(t *testing.T) {
		t.Parallel()
		long := strings.Repeat("v", 513)
		for name, tc := range map[string]struct {
			parent map[string]any
			want   string
		}{
			"a_number":               {map[string]any{"traceparent": 42}, `{"request_id":"req-size"}`},
			"an_empty_string":        {map[string]any{"traceparent": ""}, `{"request_id":"req-size"}`},
			"a_traceparent_too_long": {map[string]any{"traceparent": long}, `{"request_id":"req-size"}`},
			"a_tracestate_alone":     {map[string]any{"tracestate": testTraceState}, `{"request_id":"req-size"}`},
			"a_tracestate_too_long": {
				map[string]any{"traceparent": testTraceParent, "tracestate": long},
				`{"request_id":"req-size","traceparent":"` + testTraceParent + `"}`,
			},
		} {
			t.Run(name, func(t *testing.T) {
				t.Parallel()
				assert.JSONEq(t, tc.want, run(t, tc.parent, nil))
			})
		}
	})
}

// withoutPad decodes a metadata object and returns its keys other than "pad",
// and the pad's length, so a failure does not print kilobytes of padding.
func withoutPad(t *testing.T, metadata string) (map[string]any, int) {
	t.Helper()
	var keys map[string]any
	require.NoError(t, json.Unmarshal([]byte(metadata), &keys))
	pad, _ := keys["pad"].(string)
	delete(keys, "pad")
	return keys, len(pad)
}

// mustJSON marshals v.
func mustJSON(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	require.NoError(t, err)
	return string(b)
}

// TestPeriodicFireInheritsNoTraceContext guards the boundary of inheritance: a
// periodic fire has no finishing job, so it carries no trace context and starts
// a new trace, even from a Scheduler whose Client has a hook.
func TestPeriodicFireInheritsNoTraceContext(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	_, client := hookedClient(db)
	t0 := time.Now().UTC().Truncate(time.Second)
	require.NoError(t, UpsertPeriodic(clockCtx(context.Background(), models.NewFixedClock(t0)), execOf(db), PeriodicSpec{
		Slug: "trace-every-minute", Kind: "trace.periodic", Every: time.Minute, Active: true,
	}))
	s := newSchedulerCfg(t, SchedulerConfig{DB: execOf(db), Client: client})
	n, err := s.Tick(clockCtx(context.Background(), models.NewFixedClock(t0.Add(90*time.Second))))
	require.NoError(t, err)
	require.Equal(t, 1, n)

	var meta map[string]any
	require.NoError(t, json.Unmarshal(jobRowOfKind(t, db, "trace.periodic").Metadata, &meta))
	assert.NotContains(t, meta, "traceparent")
	assert.NotContains(t, meta, "tracestate")
}

// TestRetryKeepsItsOwnMetadata guards against a stale trace leaking into a
// retry: a job's own metadata is what every attempt of it is claimed with, and
// a finalize never rewrites it, even while another job's finalize inserts
// follow-ups between its attempts.
func TestRetryKeepsItsOwnMetadata(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: "trace.flaky", fn: func(_ context.Context, job *Job[json.RawMessage]) (Result, error) {
		if job.Attempt == 1 {
			return Result{}, assert.AnError
		}
		return Result{}, nil
	}})
	Register(reg, stampTestWorker{kind: "trace.other", fn: func(context.Context, *Job[json.RawMessage]) (Result, error) {
		return Result{FollowUps: []FollowUp{{Kind: "trace.other.child"}}}, nil
	}})
	Register(reg, stampTestWorker{kind: "trace.other.child"})
	original := map[string]any{"traceparent": testTraceParent, "tracestate": testTraceState}
	flaky := enqueueTraced(t, db, "trace.flaky", "req-flaky", original)
	enqueueTraced(t, db, "trace.other", "req-other", map[string]any{"traceparent": testChildTraceParent})
	require.NoError(t, drainWithin(traceRunner(t, db, reg, nil)))

	row := jobRowByID(t, db, flaky)
	assert.Equal(t, string(StateSucceeded), row.State)
	assert.Len(t, runsOf(t, db, flaky), 2, "the job ran twice")
	assert.JSONEq(t, mustJSON(t, withRequestID(original, "req-flaky")), string(row.Metadata),
		"the retried job's metadata is its own")
}

// withRequestID returns meta with the request id added.
func withRequestID(meta map[string]any, requestID string) map[string]any {
	out := maps.Clone(meta)
	out["request_id"] = requestID
	return out
}
