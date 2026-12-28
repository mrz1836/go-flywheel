package core

import (
	"context"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/ctxutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestFollowUpRowColumns pins every column of the row a follow-up is inserted as: what
// the FollowUp sets, what its kind's Defaults fill in, and what neither names. Each case
// changes only the columns it is about in the row of a follow-up that sets nothing, so a
// column that comes out otherwise, or that starts to be written, fails it.
func TestFollowUpRowColumns(t *testing.T) {
	t.Parallel()
	const parentID = "01960000-0000-7000-8000-000000000001"
	now := hotPathClock()
	later := now.Add(90 * time.Minute)
	ptr := func(s string) *string { return &s }
	ms := func(n int) *int { return &n }
	allDefaults := func(t *testing.T) *kindDefaults {
		d, err := kindDefaultsOf("invoice.send", InsertOpts{
			Queue: "billing", Priority: 30, MaxAttempts: 3, Timeout: 20 * time.Second, ExecutorClass: "batch",
			Tags: []string{"invoices"},
		})
		require.NoError(t, err)
		return d
	}
	hooked := func(ctx context.Context) context.Context {
		c := NewClientWithOptions(newDB(t), ClientOpts{InsertHook: func(_ context.Context, in InsertInfo) map[string]any {
			return map[string]any{
				"queue": in.Queue, "parent": in.ParentJobID, "by": in.SpawnedBy, "note": "a\x00b",
			}
		}})
		return withInsertClient(ctx, c)
	}

	for name, tc := range map[string]struct {
		fu        FollowUp // its Kind is invoice.send
		defaults  func(t *testing.T) *kindDefaults
		inherited traceContext
		ctx       func(ctx context.Context) context.Context
		clock     dbClock
		want      func(row *jobRow)
	}{
		"nothing set": {want: func(*jobRow) {}},
		"args": {
			fu:   FollowUp{Args: map[string]int{"n": 1}},
			want: func(row *jobRow) { row.Args = jsonText(`{"n":1}`) },
		},
		"empty JSON args": {
			fu:   FollowUp{Args: []byte(nil)},
			want: func(row *jobRow) { row.Args = jsonText(`{}`) },
		},
		"args that are JSON already": {
			fu:   FollowUp{Args: []byte(`{"n": 1}`)},
			want: func(row *jobRow) { row.Args = jsonText(`{"n":1}`) },
		},
		"args with a NUL": {
			fu:   FollowUp{Args: map[string]string{"to": "a\x00b"}},
			want: func(row *jobRow) { row.Args = jsonText(`{"to":"a\ufffdb"}`) },
		},
		"queue": {
			fu:   FollowUp{Queue: "mail"},
			want: func(row *jobRow) { row.Queue = "mail" },
		},
		"priority": {
			fu:   FollowUp{Priority: 7},
			want: func(row *jobRow) { row.Priority = 7 },
		},
		"a negative priority": {
			fu:   FollowUp{Priority: -5},
			want: func(row *jobRow) { row.Priority = -5 },
		},
		"executor class": {
			fu:   FollowUp{ExecutorClass: "gpu"},
			want: func(row *jobRow) { row.ExecutorClass = "gpu" },
		},
		"tags": {
			fu:   FollowUp{Tags: []string{"urgent", "eu", "urgent"}},
			want: func(row *jobRow) { row.Tags = jsonText(`["urgent","eu"]`) },
		},
		"metadata": {
			fu:   FollowUp{Metadata: map[string]any{"source": "import", "note": "a\x00b"}},
			want: func(row *jobRow) { row.Metadata = jsonText(`{"note":"a\ufffdb","source":"import"}`) },
		},
		"the request id and trace context it inherits": {
			fu:        FollowUp{Metadata: map[string]any{"source": "import"}},
			inherited: traceContext{parent: "00-1-2-01", state: "v=1"},
			ctx:       func(ctx context.Context) context.Context { return ctxutil.WithRequestID(ctx, "req-1") },
			want: func(row *jobRow) {
				row.Metadata = jsonText(`{"request_id":"req-1","source":"import","traceparent":"00-1-2-01","tracestate":"v=1"}`)
			},
		},
		"metadata of the insert hook, for a child of the job": {
			fu:  FollowUp{Parent: true},
			ctx: hooked,
			want: func(row *jobRow) {
				row.ParentJobID = ptr(parentID)
				row.Metadata = jsonText(`{"by":"` + parentID + `","note":"a\ufffdb","parent":"` + parentID + `","queue":"default"}`)
			},
		},
		"metadata of the insert hook, for a job of its own": {
			fu:       FollowUp{},
			defaults: allDefaults,
			ctx:      hooked,
			want: func(row *jobRow) {
				row.Queue, row.Priority, row.ExecutorClass = "billing", 30, "batch"
				row.MaxAttempts, row.TimeoutMs, row.Tags = 3, ms(20_000), jsonText(`["invoices"]`)
				row.Metadata = jsonText(`{"by":"` + parentID + `","note":"a\ufffdb","parent":"","queue":"billing"}`)
			},
		},
		"schedule": {
			fu:   FollowUp{ScheduleAt: &later},
			want: func(row *jobRow) { row.ScheduledAt = later },
		},
		"unique key": {
			fu:   FollowUp{UniqueKey: "invoice-42"},
			want: func(row *jobRow) { row.UniqueKey = ptr("invoice-42") },
		},
		"parent": {
			fu:   FollowUp{Parent: true},
			want: func(row *jobRow) { row.ParentJobID = ptr(parentID) },
		},
		"what follows its end": {
			fu: FollowUp{OnEnd: []Continuation{{On: EndFailure, Kind: "report.build"}}},
			want: func(row *jobRow) {
				row.OnEnd = jsonText(`{"own":[{"on":"failure","kind":"report.build"}]}`)
			},
		},
		"the kind's defaults": {
			defaults: allDefaults,
			want: func(row *jobRow) {
				row.Queue, row.Priority, row.ExecutorClass = "billing", 30, "batch"
				row.MaxAttempts, row.TimeoutMs, row.Tags = 3, ms(20_000), jsonText(`["invoices"]`)
			},
		},
		"the kind's max attempts alone": {
			defaults: func(*testing.T) *kindDefaults { return &kindDefaults{maxAttempts: 9} },
			want:     func(row *jobRow) { row.MaxAttempts = 9 },
		},
		"the kind's timeout alone, cut to the millisecond": {
			defaults: func(*testing.T) *kindDefaults {
				return &kindDefaults{timeout: 2500*time.Millisecond + 900*time.Microsecond}
			},
			want: func(row *jobRow) { row.TimeoutMs = ms(2500) },
		},
		"a negative timeout is none": {
			defaults: func(*testing.T) *kindDefaults { return &kindDefaults{timeout: -time.Second} },
			want:     func(*jobRow) {},
		},
		"its own options before the kind's defaults": {
			fu: FollowUp{
				Args: map[string]int{"n": 2}, Queue: "mail", Priority: 7, ExecutorClass: "gpu", Tags: []string{"urgent"},
				Metadata: map[string]any{"source": "import"}, ScheduleAt: &later, UniqueKey: "invoice-42", Parent: true,
			},
			defaults: allDefaults,
			want: func(row *jobRow) {
				row.Args, row.Metadata, row.Tags = jsonText(`{"n":2}`), jsonText(`{"source":"import"}`), jsonText(`["urgent"]`)
				row.Queue, row.Priority, row.ExecutorClass = "mail", 7, "gpu"
				row.MaxAttempts, row.TimeoutMs = 3, ms(20_000)
				row.ScheduledAt, row.UniqueKey, row.ParentJobID = later, ptr("invoice-42"), ptr(parentID)
			},
		},
		"times the database stamps": {
			clock: dbClock{at: now, server: true, postgres: true},
			want: func(row *jobRow) {
				row.CreatedAt, row.UpdatedAt, row.ScheduledAt = time.Time{}, time.Time{}, time.Time{}
			},
		},
		"a schedule beside times the database stamps": {
			fu:    FollowUp{ScheduleAt: &later},
			clock: dbClock{at: now, server: true, postgres: true},
			want: func(row *jobRow) {
				row.CreatedAt, row.UpdatedAt, row.ScheduledAt = time.Time{}, time.Time{}, later
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			ctx, at, fu := context.Background(), tc.clock, tc.fu
			fu.Kind = "invoice.send"
			if tc.ctx != nil {
				ctx = tc.ctx(ctx)
			}
			if at == (dbClock{}) {
				at = dbClock{at: now}
			}
			var d *kindDefaults
			if tc.defaults != nil {
				d = tc.defaults(t)
			}

			got, err := buildChildRow(ctx, at, fu, parentID, d, tc.inherited)
			require.NoError(t, err)

			assert.Regexp(t, `^[0-9a-f]{8}-[0-9a-f]{4}-7[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$`, got.ID, "a fresh id")
			want := jobRow{
				ID: got.ID, CreatedAt: now, UpdatedAt: now, ScheduledAt: now,
				Kind: "invoice.send", Queue: "default", State: "available", Priority: 100, MaxAttempts: 25,
				Args: jsonText(`null`), Metadata: jsonText(`{}`), Tags: jsonText(`[]`),
			}
			tc.want(&want)
			assert.Equal(t, want, got)
		})
	}
}
