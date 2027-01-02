package flywheeltest_test

import (
	"context"
	"fmt"
	"math"
	"reflect"
	"strings"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// sendReceipt is the job most of these tests look for.
type sendReceipt struct {
	OrderID int64 `json:"order_id"`
}

// Kind names the receipt kind.
func (sendReceipt) Kind() string { return "send_receipt" }

// resizeImage is a job of another kind.
type resizeImage struct {
	Path string `json:"path"`
}

// Kind names the resize kind.
func (resizeImage) Kind() string { return "resize_image" }

// anyJSON is args of any kind and any JSON, so the cases of one test can share a
// database without seeing each other's jobs.
type anyJSON struct{ kind, text string }

// Kind returns the case's kind.
func (a anyJSON) Kind() string { return a.kind }

// MarshalJSON returns the text.
func (a anyJSON) MarshalJSON() ([]byte, error) { return []byte(a.text), nil }

// UnmarshalJSON keeps the text.
func (a *anyJSON) UnmarshalJSON(text []byte) error { a.text = string(text); return nil }

// insert enqueues args and returns the job's id.
func insert[A flywheel.Args](t *testing.T, db flywheel.Executor, args A, opts flywheel.InsertOpts) string {
	t.Helper()
	id, err := flywheel.Insert(t.Context(), flywheel.NewClient(db), args, opts)
	require.NoError(t, err)
	return id
}

// begin opens a transaction on db, rolled back at the end of the test.
func begin(t *testing.T, db flywheel.Executor) flywheel.TxExecutor {
	t.Helper()
	tx, err := db.(flywheel.Beginner).Begin(t.Context())
	require.NoError(t, err)
	t.Cleanup(func() { _ = tx.Rollback(context.Background()) })
	return tx
}

// lines joins the lines of a failure message.
func lines(text ...string) string { return strings.Join(text, "\n") }

// theOpenTransactionHint ends the message of a check that found no job with the
// wanted args through a pool.
const theOpenTransactionHint = "  a job enqueued in a transaction that is still open is seen only through it: if yours is, pass the transaction as db"

// TestRequireEnqueuedInOpenTransaction proves the checks read what the executor
// they are given can see: a job enqueued in a transaction is found through it
// and not on the pool, on the pool too once it commits, and nowhere after a
// rollback.
func TestRequireEnqueuedInOpenTransaction(t *testing.T) {
	t.Parallel()
	checkInOpenTransaction(t, flywheeltest.NewDB(t))
}

func checkInOpenTransaction(t *testing.T, db flywheel.Executor) {
	t.Helper()
	ctx, args := t.Context(), sendReceipt{OrderID: 42}
	tx := begin(t, db)
	id, err := flywheel.Insert(ctx, flywheel.NewClient(db), args, flywheel.InsertOpts{Exec: tx})
	require.NoError(t, err)

	job := flywheeltest.RequireEnqueued(t, tx, args, flywheel.InsertOpts{})
	assert.Equal(t, id, job.ID)
	assert.Equal(t, args, job.Args)
	flywheeltest.RequireNotEnqueued[sendReceipt](t, db)
	assert.Empty(t, flywheeltest.Enqueued[sendReceipt](t, db))
	assert.Equal(t, lines(
		`no "send_receipt" job was enqueued`,
		`  want  args {"order_id":42}`,
		`  the jobs table is empty`,
		theOpenTransactionHint,
	), failure(t, func(tb testing.TB) { flywheeltest.RequireEnqueued(tb, db, args, flywheel.InsertOpts{}) }))
	assert.Equal(t, lines(
		`a "send_receipt" job was enqueued, want none`,
		`    `+id+`  available  args {"order_id":42}   queue default`,
	), failure(t, func(tb testing.TB) { flywheeltest.RequireNotEnqueued[sendReceipt](tb, tx) }))

	require.NoError(t, tx.Commit(ctx))
	assert.Equal(t, id, flywheeltest.RequireEnqueued(t, db, args, flywheel.InsertOpts{}).ID)
	failure(t, func(tb testing.TB) { flywheeltest.RequireNotEnqueued[sendReceipt](tb, db) })

	undone, image := begin(t, db), resizeImage{Path: "a.png"}
	insert(t, undone, image, flywheel.InsertOpts{})
	flywheeltest.RequireEnqueued(t, undone, image, flywheel.InsertOpts{})
	assert.Equal(t, lines( // through a transaction, there is no hint to use one
		`no "archive" job was enqueued`,
		`  want  args {}`,
		`  jobs of other kinds: resize_image (1), send_receipt (1)`,
	), failure(t, func(tb testing.TB) {
		flywheeltest.RequireEnqueued(tb, undone, anyJSON{"archive", `{}`}, flywheel.InsertOpts{})
	}))
	require.NoError(t, undone.Rollback(ctx))
	flywheeltest.RequireNotEnqueued[resizeImage](t, db)
}

// optionCase is one option of an insert: a job stored with it matches same, and
// not other, which it differs from in the one line difference.
type optionCase struct {
	name                string
	stored, same, other flywheel.InsertOpts
	difference          string
}

// TestRequireEnqueuedComparesEachOption proves each option that is set in want is
// compared with what the insert stored, in the form it is stored in.
func TestRequireEnqueuedComparesEachOption(t *testing.T) {
	t.Parallel()
	checkEachOption(t, flywheeltest.NewDB(t))
}

func checkEachOption(t *testing.T, db flywheel.Executor) {
	t.Helper()
	parent := insert(t, db, resizeImage{Path: "a.png"}, flywheel.InsertOpts{})
	stranger := "0197c1f6-0000-7000-8000-000000000000"
	at := time.Date(2026, 3, 2, 9, 0, 0, 123456789, time.FixedZone("", 3600))
	sameMicrosecond, nextMicrosecond := at.Truncate(time.Microsecond).UTC(), at.Add(time.Microsecond)
	const day = 24 * time.Hour
	type opts = flywheel.InsertOpts
	onEnd := func(list ...flywheel.Continuation) opts { return opts{OnEnd: list} }
	alertWith := func(args any) opts {
		return onEnd(flywheel.Continuation{On: flywheel.EndAny, Kind: "alert", Args: args})
	}
	refund := flywheel.Continuation{On: flywheel.EndFailure, Kind: "refund", Queue: "money", Priority: 5, Tags: []string{"eu", "vip"}}
	alert := flywheel.Continuation{On: flywheel.EndAny, Kind: "alert", Args: map[string]any{"n": 1, "to": "ops"}}
	limited := flywheel.Continuation{On: flywheel.EndAny, Kind: "digest", Args: struct{}{}, Limit: flywheel.LimitKey{Name: "customer", Key: "42"}}
	for _, tc := range []optionCase{
		{"queue", opts{Queue: "mail"}, opts{Queue: "mail"}, opts{Queue: "bulk mail"}, `queue: got mail, want "bulk mail"`},
		{"queue by default", opts{}, opts{Queue: "default"}, opts{Queue: "mail"}, `queue: got default, want mail`},
		{"priority", opts{Priority: 5}, opts{Priority: 5}, opts{Priority: 100}, `priority: got 5, want 100`},
		{"max attempts", opts{MaxAttempts: 3}, opts{MaxAttempts: 3}, opts{MaxAttempts: 25}, `max_attempts: got 3, want 25`},
		{"executor class", opts{ExecutorClass: "gpu"}, opts{ExecutorClass: "gpu"}, opts{ExecutorClass: "cpu"}, `executor_class: got gpu, want cpu`},
		{"no executor class", opts{}, opts{}, opts{ExecutorClass: "gpu"}, `executor_class: got none, want gpu`},
		{"unique key", opts{UniqueKey: "order:1"}, opts{UniqueKey: "order:1"}, opts{UniqueKey: "order:2"}, `unique_key: got order:1, want order:2`},
		{"the other unique key", opts{UniqueActiveKey: "order:3"}, opts{}, opts{UniqueKey: "order:3"}, `unique_key: got none, want order:3`},
		{"unique active key", opts{UniqueActiveKey: "order:4"}, opts{UniqueActiveKey: "order:4"}, opts{UniqueActiveKey: "order:5"}, `unique_active_key: got order:4, want order:5`},
		{"parent", opts{Parent: &parent}, opts{Parent: &parent}, opts{Parent: &stranger}, `parent: got ` + parent + `, want ` + stranger},
		{"timeout in whole milliseconds", opts{Timeout: 1500400 * time.Microsecond}, opts{Timeout: 1500 * time.Millisecond}, opts{Timeout: 1501 * time.Millisecond}, `timeout: got 1.5s, want 1.501s`},
		{"no timeout", opts{}, opts{Timeout: -1}, opts{Timeout: time.Minute}, `timeout: got none, want 1m0s`},
		{"schedule to the microsecond", opts{ScheduleAt: &at}, opts{ScheduleAt: &sameMicrosecond}, opts{ScheduleAt: &nextMicrosecond}, `schedule_at: got 2026-03-02 08:00:00.123456 UTC, want 2026-03-02 08:00:00.123457 UTC`},
		{"expiry to the microsecond", opts{ExpiresAt: &at}, opts{ExpiresAt: &sameMicrosecond}, opts{ExpiresAt: &nextMicrosecond}, `expires_at: got 2026-03-02 08:00:00.123456 UTC, want 2026-03-02 08:00:00.123457 UTC`},
		{"no expiry", opts{}, opts{ExpiresIn: -time.Hour}, opts{ExpiresAt: &sameMicrosecond}, `expires_at: got none, want 2026-03-02 08:00:00.123456 UTC`},
		{"expiry after the due time", opts{ScheduleAt: &at, ExpiresIn: 90 * time.Second}, opts{ExpiresIn: 90 * time.Second}, opts{ExpiresIn: time.Minute}, `expires_in: got 1m30s, want 1m0s`},
		{"expiry after the due time, rounded up", opts{ScheduleAt: &at, ExpiresIn: time.Minute + 1}, opts{ExpiresIn: time.Minute + time.Microsecond}, opts{ExpiresIn: -1}, `expires_in: got 1m0.000001s, want none`},
		{"expiry a little too early", opts{ScheduleAt: &at, ExpiresIn: time.Minute}, opts{ExpiresIn: time.Minute}, opts{ExpiresIn: time.Minute + time.Microsecond}, `expires_in: got 1m0s, want 1m0.000001s`},
		{"expiry a tenth later", opts{ScheduleAt: &at, ExpiresIn: 66 * time.Second}, opts{ExpiresIn: time.Minute}, opts{ExpiresIn: 59900 * time.Millisecond}, `expires_in: got 1m6s, want 59.9s`},
		{"an expiry in some centuries", opts{ScheduleAt: &at, ExpiresIn: 280 * 365 * day}, opts{ExpiresIn: 280 * 365 * day}, opts{ExpiresIn: day}, `expires_in: got 2452800h0m0s, want 24h0m0s`},
		{"expiry a second later", opts{ScheduleAt: &at, ExpiresIn: 6 * time.Second}, opts{ExpiresIn: 5 * time.Second}, opts{ExpiresIn: 4900 * time.Millisecond}, `expires_in: got 6s, want 4.9s`},
		{"no expiry after the due time", opts{}, opts{}, opts{ExpiresIn: time.Minute}, `expires_in: got none, want 1m0s`},
		{"some of the tags", opts{Tags: []string{"billing", "eu"}}, opts{Tags: []string{"eu"}}, opts{Tags: []string{"eu", "urgent", "vip"}}, `tags: got ["billing","eu"], missing ["urgent","vip"]`},
		{"metadata", opts{Metadata: map[string]any{"tenant": "t1", "n": 3}}, opts{Metadata: map[string]any{"n": 3.0}}, opts{Metadata: map[string]any{"tenant": "t2"}}, `metadata.tenant: got "t1", want "t2"`},
		{"metadata that isn't there", opts{}, opts{Metadata: map[string]any{}}, opts{Metadata: map[string]any{"tenant": nil}}, `metadata.tenant: missing, want null`},
		{"a queue that is called none", opts{Queue: "none"}, opts{Queue: "none"}, opts{Queue: "mail"}, `queue: got "none", want mail`},
		{"text that looks the same", opts{UniqueKey: "caf\u00e9"}, opts{UniqueKey: "caf\u00e9"}, opts{UniqueKey: "cafe\u0301"}, `unique_key: got "caf\u00e9", want "cafe\u0301"`},
		{"a space that looks the same", opts{Tags: []string{"a b"}}, opts{Tags: []string{"a b"}}, opts{Tags: []string{"a\u00a0b"}}, `tags: got ["a b"], missing ["a\u00a0b"]`},
		{"text in another script", opts{UniqueKey: "naïve"}, opts{}, opts{UniqueKey: "日本"}, `unique_key: got naïve, want 日本`},
		{"request id", opts{RequestID: "r1"}, opts{RequestID: "r1"}, opts{RequestID: "r2"}, `request_id: got r1, want r2`},
		{"no request id", opts{}, opts{}, opts{RequestID: "r2"}, `request_id: got none, want r2`},
		{
			"some of what follows it", onEnd(refund, alert), onEnd(flywheel.Continuation{On: flywheel.EndFailure, Kind: "refund", Tags: []string{"vip"}}),
			onEnd(flywheel.Continuation{On: flywheel.EndSuccess, Kind: "refund"}, alert),
			`on_end: got [{"on":"failure","kind":"refund","queue":"money","priority":5,"tags":["eu","vip"]},` +
				`{"on":"any","kind":"alert","args":{"n":1,"to":"ops"}}], missing [{"on":"success","kind":"refund"}]`,
		},
		{
			"the args of what follows it", onEnd(alert), onEnd(flywheel.Continuation{On: flywheel.EndAny, Kind: "alert", Args: anyJSON{text: `{"to":"ops","n":1.0}`}}),
			onEnd(flywheel.Continuation{On: flywheel.EndAny, Kind: "alert"}),
			`on_end: got [{"on":"any","kind":"alert","args":{"n":1,"to":"ops"}}], missing [{"on":"any","kind":"alert"}]`,
		},
		{
			"args of what follows it that are JSON already", alertWith([]byte(`{"n":1}`)), alertWith([]byte(`{"n":1}`)), alertWith([]byte(`{"n":2}`)),
			`on_end: got [{"on":"any","kind":"alert","args":{"n":1}}], missing [{"on":"any","kind":"alert","args":{"n":2}}]`,
		},
		{
			"no args for what follows it", alertWith([]byte(nil)), alertWith([]byte{}), alertWith(nil),
			`on_end: got [{"on":"any","kind":"alert","args":{}}], missing [{"on":"any","kind":"alert"}]`,
		},
		{
			"the routing of what follows it", onEnd(refund), onEnd(refund), onEnd(flywheel.Continuation{On: flywheel.EndFailure, Kind: "refund", ExecutorClass: "gpu"}),
			`on_end: got [{"on":"failure","kind":"refund","queue":"money","priority":5,"tags":["eu","vip"]}], ` +
				`missing [{"on":"failure","kind":"refund","executor_class":"gpu"}]`,
		},
		{
			"the limit of what follows it", onEnd(limited), onEnd(limited), onEnd(flywheel.Continuation{On: flywheel.EndAny, Kind: "digest", Args: struct{}{}, Limit: flywheel.LimitKey{Key: "7"}}),
			`on_end: got [{"on":"any","kind":"digest","args":{},"limit":{"name":"customer","key":"42"}}], ` +
				`missing [{"on":"any","kind":"digest","args":{},"limit":{"name":"","key":"7"}}]`,
		},
		{"limit", opts{Limit: limited.Limit}, opts{Limit: limited.Limit}, opts{Limit: flywheel.LimitKey{Name: "customer"}}, `limit: got customer=42, want customer`},
		{"the key of a limit", opts{Limit: limited.Limit}, opts{Limit: flywheel.LimitKey{Key: "42"}}, opts{Limit: flywheel.LimitKey{Key: "7"}}, `limit: got customer=42, want =7`},
		{"no limit", opts{}, opts{}, opts{Limit: flywheel.LimitKey{Key: "7"}}, `limit: got none, want =7`},
		{"nothing follows it", opts{}, onEnd(), onEnd(flywheel.Continuation{On: flywheel.EndAny, Kind: "alert"}), `on_end: got none, missing [{"on":"any","kind":"alert"}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			args := anyJSON{kind: "option." + tc.name, text: `{}`}
			id := insert(t, db, args, tc.stored)
			assert.Equal(t, id, flywheeltest.RequireEnqueued(t, db, args, flywheel.InsertOpts{}).ID, "nothing set, nothing checked")
			assert.Equal(t, id, flywheeltest.RequireEnqueued(t, db, args, tc.same).ID)

			message := failure(t, func(tb testing.TB) { flywheeltest.RequireEnqueued(tb, db, args, tc.other) })
			assert.Equal(t, []string{tc.difference}, differencesIn(message))
		})
	}

	// Not in the table: PostgreSQL gives the character back as itself, and SQLite its escape.
	t.Run("a NUL in the args of what follows it", func(t *testing.T) {
		args := anyJSON{kind: "option.nul", text: `{}`}
		id := insert(t, db, args, alertWith("a\x00b"))
		assert.Equal(t, id, flywheeltest.RequireEnqueued(t, db, args, alertWith("a\x00b")).ID)
		failure(t, func(tb testing.TB) { flywheeltest.RequireEnqueued(tb, db, args, alertWith("a\x00c")) })
	})
}

// differencesIn returns the differences a failure message lists.
func differencesIn(message string) []string {
	var found []string
	for line := range strings.Lines(message) {
		if text, ok := strings.CutPrefix(line, "        "); ok {
			found = append(found, strings.TrimSuffix(text, "\n"))
		}
	}
	return found
}

// TestRequireEnqueuedRefusesExec proves the option that says where a job is
// written is refused, since db says where to look. Nothing is read, so there is no
// twin for PostgreSQL.
func TestRequireEnqueuedRefusesExec(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	assert.Equal(t, "want.Exec is set: to look for a job in a transaction, pass the transaction as db and leave Exec nil", failure(t, func(tb testing.TB) {
		flywheeltest.RequireEnqueued(tb, db, sendReceipt{OrderID: 42}, flywheel.InsertOpts{Exec: db})
	}))
}

// TestEnqueuedInsertOptionsAreAllCompared proves RequireEnqueued compares every
// field of InsertOpts, whatever they are today. For each one it enqueues a job
// without it, which must not match a want that sets it and nothing else, and one
// with it, which must.
func TestEnqueuedInsertOptionsAreAllCompared(t *testing.T) {
	t.Parallel()
	checkEveryOptionIsCompared(t, flywheeltest.NewDB(t))
}

func checkEveryOptionIsCompared(t *testing.T, db flywheel.Executor) {
	t.Helper()
	options := reflect.TypeFor[flywheel.InsertOpts]()
	for i := range options.NumField() {
		field := options.Field(i)
		t.Run(field.Name, func(t *testing.T) {
			var want flywheel.InsertOpts
			reflect.ValueOf(&want).Elem().Field(i).Set(sampleOption(t, field, db))

			without := anyJSON{kind: "without." + field.Name, text: `{}`}
			insert(t, db, without, flywheel.InsertOpts{})
			flywheeltest.RequireEnqueued(t, db, without, flywheel.InsertOpts{})
			failed, _ := runRecorded(t, func(tb testing.TB) { flywheeltest.RequireEnqueued(tb, db, without, want) }).result()
			require.True(t, failed, "RequireEnqueued doesn't compare InsertOpts.%s: it matches a job enqueued without it", field.Name)

			if want.Exec != nil {
				return // it says where a job is written, so no stored job has it
			}
			with := anyJSON{kind: "with." + field.Name, text: `{}`}
			insert(t, db, with, want)
			flywheeltest.RequireEnqueued(t, db, with, want)
		})
	}
}

// sampleOption returns a value for one field of InsertOpts that no job has by
// default.
func sampleOption(t *testing.T, field reflect.StructField, db flywheel.Executor) reflect.Value {
	t.Helper()
	text, at := "sample", time.Now().Add(time.Hour)
	for _, sample := range []any{
		text, &text, flywheel.ExecutorClass(text), 7, time.Minute, &at,
		[]string{text},
		map[string]any{text: 1},
		[]flywheel.Continuation{{On: flywheel.EndAny, Kind: text}},
		flywheel.LimitKey{Name: text, Key: text},
	} {
		if value := reflect.ValueOf(sample); value.Type() == field.Type {
			return value
		}
	}
	if value := reflect.ValueOf(db); value.Type().AssignableTo(field.Type) {
		return value
	}
	t.Fatalf("InsertOpts.%s is a %s: add a value of that type to the samples", field.Name, field.Type)
	return reflect.Value{}
}

// jsonCase is a pair of JSON texts: args as they are stored, and as they are
// wanted, with the line that names their first difference, or none.
type jsonCase struct{ name, stored, want, difference string }

// TestRequireEnqueuedArgsByValue proves args are compared as JSON values, not as
// text: PostgreSQL stores them with its own order, spaces and number forms.
func TestRequireEnqueuedArgsByValue(t *testing.T) {
	t.Parallel()
	checkArgsByValue(t, flywheeltest.NewDB(t))
}

func checkArgsByValue(t *testing.T, db flywheel.Executor) {
	t.Helper()
	checkJSON(t, db, []jsonCase{
		{"key order and spaces", `{"b":[1,2],"a":{"y":null,"x":true}}`, `{ "a": {"x": true, "y": null}, "b": [1, 2] }`, ""},
		{"an integer above 2^53", `{"id":9007199254740993}`, `{"id":9007199254740993}`, ""},
		{"two integers one float64 can't tell apart", `{"id":9007199254740993}`, `{"id":9007199254740992}`, `args.id: got 9007199254740993, want 9007199254740992`},
		{"a small number", `{"rate":1e-7}`, `{"rate":0.0000001}`, ""},
		{"a large number", `{"rate":1.5E+3}`, `{"rate":1500.0}`, ""},
		{"zero", `{"rate":-0.0}`, `{"rate":0}`, ""},
		{"escapes", `{"html":"\u003cb\u003e & \u00e9"}`, `{"html":"<b> & é"}`, ""},
	})

	largest := sendReceipt{OrderID: math.MaxInt64}
	insert(t, db, largest, flywheel.InsertOpts{})
	assert.Equal(t, largest, flywheeltest.RequireEnqueued(t, db, largest, flywheel.InsertOpts{}).Args)
}

// TestRequireEnqueuedNamesTheFirstDifference proves the message names the first
// path at which the args differ, and both values there.
func TestRequireEnqueuedNamesTheFirstDifference(t *testing.T) {
	t.Parallel()
	checkFirstDifference(t, flywheeltest.NewDB(t))
}

func checkFirstDifference(t *testing.T, db flywheel.Executor) {
	t.Helper()
	long := strings.Repeat("é", 300)
	checkJSON(t, db, []jsonCase{
		{"a value", `{"order_id":41,"to":"a"}`, `{"order_id":42,"to":"b"}`, `args.order_id: got 41, want 42`},
		{"a nested value", `{"items":[{"sku":"a"},{"sku":"b"},{"sku":"c"}]}`, `{"items":[{"sku":"a"},{"sku":"b"},{"sku":"d"}]}`, `args.items[2].sku: got "c", want "d"`},
		{"a missing key", `{"to":"a"}`, `{"note":null,"to":"a"}`, `args.note: missing, want null`},
		{"an unexpected key", `{"note":"x","to":"a"}`, `{"to":"a"}`, `args.note: got "x", want no such key`},
		{"a missing item", `{"items":[1]}`, `{"items":[1,{"a":2}]}`, `args.items[1]: missing, want {"a":2}`},
		{"an unexpected item", `{"items":[1,2]}`, `{"items":[1]}`, `args.items[1]: got 2, want no such item`},
		{"another type", `{"order_id":"42"}`, `{"order_id":42}`, `args.order_id: got "42", want 42`},
		{"an object for a value", `{"to":{"name":"a"}}`, `{"to":"a"}`, `args.to: got {"name":"a"}, want "a"`},
		{"a value for an object", `{"to":null}`, `{"to":{}}`, `args.to: got null, want {}`},
		{"the args themselves", `[1]`, `{"a":1}`, `args: got [1], want {"a":1}`},
		{"a key that isn't a name", `{"a.b":{"":1}}`, `{"a.b":{"":2}}`, `args["a.b"][""]: got 1, want 2`},
		{"markup as it is", `{"html":"<b>&"}`, `{"html":"<i>&"}`, `args.html: got "<b>&", want "<i>&"`},
		{"text that looks the same", `{"to":"caf\u00e9"}`, `{"to":"cafe\u0301"}`, `args.to: got "caf\u00e9", want "cafe\u0301"`},
		{"a no-break space", `{"to":"a\u00a0b"}`, `{"to":"a b"}`, `args.to: got "a\u00a0b", want "a b"`},
		{"a character with no width", `{"to":{"n":"a\u200bb"}}`, `{"to":"é"}`, `args.to: got {"n":"a\u200bb"}, want "\u00e9"`},
		{"a key that looks the same", `{"\u00e9":1}`, `{"e\u0301":1}`, `args["e\u0301"]: missing, want 1`},
		{"text in another script", `{"to":"café"}`, `{"to":"日本 ☕"}`, `args.to: got "café", want "日本 ☕"`},
		{"a number too large to work out", `{"n":1}`, `{"n":1e999999999}`, `args.n: got 1, want 1e999999999`},
		{
			"a long value", `{"body":"` + long + `"}`, `{"body":"x"}`,
			`args.body: got "` + strings.Repeat("é", 99) + `… (602 bytes), want "x"`,
		},
		{
			"long values that differ late", `{"body":"` + long + `a"}`, `{"body":"` + long + `b"}`,
			`args.body: got …` + strings.Repeat("é", 20) + `a" (603 bytes), want …` + strings.Repeat("é", 20) + `b" (603 bytes)`,
		},
	})
}

// checkJSON stores each case's args and expects them to match what the case
// wants, or to differ from it in the line it names.
func checkJSON(t *testing.T, db flywheel.Executor, cases []jsonCase) {
	t.Helper()
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			id := insert(t, db, anyJSON{"json." + tc.name, tc.stored}, flywheel.InsertOpts{})
			want := anyJSON{"json." + tc.name, tc.want}
			if tc.difference == "" {
				assert.Equal(t, id, flywheeltest.RequireEnqueued(t, db, want, flywheel.InsertOpts{}).ID)
				return
			}
			message := failure(t, func(tb testing.TB) { flywheeltest.RequireEnqueued(tb, db, want, flywheel.InsertOpts{}) })
			assert.Equal(t, []string{tc.difference}, differencesIn(message))
		})
	}
}

// TestRequireEnqueuedComparesNumbersOfAnySize proves a number too large to work
// out is compared by its text, at once. PostgreSQL refuses to store one, so this
// has no twin there.
func TestRequireEnqueuedComparesNumbersOfAnySize(t *testing.T) {
	t.Parallel()
	start := time.Now()
	checkJSON(t, flywheeltest.NewDB(t), []jsonCase{
		{"the same", `{"n":1e999999999}`, `{"n":1e999999999}`, ""},
		{"another", `{"n":1e999999999}`, `{"n":1e999999998}`, `args.n: got 1e999999999, want 1e999999998`},
		{"a small one", `{"n":-1e-999999999}`, `{"n":-1e-999999998}`, `args.n: got -1e-999999999, want -1e-999999998`},
	})
	assert.Less(t, time.Since(start), 5*time.Second)
}

// TestRequireEnqueuedRefusesTwo proves two jobs that match are a failure, which
// lists both, and that an option only one of them has tells them apart.
func TestRequireEnqueuedRefusesTwo(t *testing.T) {
	t.Parallel()
	checkRefusesTwo(t, flywheeltest.NewDB(t))
}

func checkRefusesTwo(t *testing.T, db flywheel.Executor) {
	t.Helper()
	args := sendReceipt{OrderID: 42}
	first := insert(t, db, args, flywheel.InsertOpts{Queue: "mail"})
	insert(t, db, sendReceipt{OrderID: 41}, flywheel.InsertOpts{})
	second := insert(t, db, args, flywheel.InsertOpts{})
	assert.Equal(t, lines(
		`2 "send_receipt" jobs match, want exactly one`,
		`  want  args {"order_id":42}`,
		`  found:`,
		`    `+first+`  available  args {"order_id":42}   queue mail`,
		`    `+second+`  available  args {"order_id":42}   queue default`,
		`  if the code should enqueue them all, set another option in want to pick one, or read them with Enqueued`,
	), failure(t, func(tb testing.TB) { flywheeltest.RequireEnqueued(tb, db, args, flywheel.InsertOpts{}) }))
	assert.Equal(t, first, flywheeltest.RequireEnqueued(t, db, args, flywheel.InsertOpts{Queue: "mail"}).ID)
}

// TestRequireEnqueuedShowsWhatIsThere proves the failure says what was enqueued
// instead, word for word.
func TestRequireEnqueuedShowsWhatIsThere(t *testing.T) {
	t.Parallel()
	checkShowsWhatIsThere(t, flywheeltest.NewDB(t))
}

func checkShowsWhatIsThere(t *testing.T, db flywheel.Executor) {
	t.Helper()
	args, mail := sendReceipt{OrderID: 42}, flywheel.InsertOpts{Queue: "mail"}
	requireMail := func(tb testing.TB) { flywheeltest.RequireEnqueued(tb, db, args, mail) }
	assert.Equal(t, lines(
		`no "send_receipt" job was enqueued`,
		`  want  args {"order_id":42}   queue mail`,
		`  the jobs table is empty`,
		theOpenTransactionHint,
	), failure(t, requireMail))

	remove(t, db, insert(t, db, anyJSON{"archive", `{}`}, flywheel.InsertOpts{}))
	assert.Equal(t, lines(
		`no "send_receipt" job was enqueued`,
		`  want  args {"order_id":42}   queue mail`,
		`  the jobs table has only deleted jobs, which don't count`,
		theOpenTransactionHint,
	), failure(t, requireMail))

	remove(t, db, insert(t, db, args, mail))
	assert.Equal(t, lines(
		`no "send_receipt" job matches`,
		`  want  args {"order_id":42}   queue mail`,
		`  1 deleted job of this kind doesn't count`,
		theOpenTransactionHint,
	), failure(t, requireMail))

	remove(t, db, insert(t, db, args, mail))
	insert(t, db, resizeImage{Path: "a.png"}, flywheel.InsertOpts{})
	insert(t, db, resizeImage{Path: "b.png"}, flywheel.InsertOpts{})
	insert(t, db, anyJSON{"archive", `{}`}, flywheel.InsertOpts{})
	assert.Equal(t, lines(
		`no "send_receipt" job matches`,
		`  want  args {"order_id":42}   queue mail`,
		`  2 deleted jobs of this kind don't count`,
		`  jobs of other kinds: archive (1), resize_image (2)`,
		theOpenTransactionHint,
	), failure(t, requireMail))

	far := insert(t, db, sendReceipt{OrderID: 40}, flywheel.InsertOpts{})
	assert.Equal(t, lines(
		`no "send_receipt" job matches`,
		`  want  args {"order_id":42}   queue mail`,
		`  found 1 job of this kind:`,
		`    `+far+`  available  args {"order_id":40}   queue default`,
		`        args.order_id: got 40, want 42`,
		`        queue: got default, want mail`,
		`  2 deleted jobs of this kind don't count`,
		`  jobs of other kinds: archive (1), resize_image (2)`,
		theOpenTransactionHint,
	), failure(t, requireMail))

	wrongArgs := insert(t, db, sendReceipt{OrderID: 41}, mail)
	wrongQueue := insert(t, db, args, flywheel.InsertOpts{})
	newestFar := insert(t, db, sendReceipt{OrderID: 39}, flywheel.InsertOpts{})
	assert.Equal(t, lines(
		`no "send_receipt" job matches`,
		`  want  args {"order_id":42}   queue mail`,
		`  found 4 jobs of this kind, the closest first:`,
		`    `+wrongQueue+`  available  args {"order_id":42}   queue default`,
		`        queue: got default, want mail`,
		`    `+wrongArgs+`  available  args {"order_id":41}   queue mail`,
		`        args.order_id: got 41, want 42`,
		`    `+newestFar+`  available  args {"order_id":39}   queue default`,
		`        args.order_id: got 39, want 42`,
		`        queue: got default, want mail`,
		`    `+far+`  available  args {"order_id":40}   queue default`,
		`        args.order_id: got 40, want 42`,
		`        queue: got default, want mail`,
		`  2 deleted jobs of this kind don't count`,
		`  jobs of other kinds: archive (1), resize_image (2)`,
	), failure(t, requireMail))
}

// remove deletes the job with this id, which only a finished job can be.
func remove(t *testing.T, db flywheel.Executor, id string) {
	t.Helper()
	require.NoError(t, flywheel.CancelJob(t.Context(), db, id))
	require.NoError(t, flywheel.DeleteJob(t.Context(), db, id))
}

// TestRequireEnqueuedShowsTheWantedArgsFirst proves the job a reader is looking
// for, the one with the wanted args, comes before jobs that differ in less, so it
// is never among those left out. It is an option that is wrong then, and there is
// no hint about a transaction.
func TestRequireEnqueuedShowsTheWantedArgsFirst(t *testing.T) {
	t.Parallel()
	checkWantedArgsFirst(t, flywheeltest.NewDB(t))
}

func checkWantedArgsFirst(t *testing.T, db flywheel.Executor) {
	t.Helper()
	want := flywheel.InsertOpts{Queue: "mail", Priority: 5}
	wanted := insert(t, db, sendReceipt{OrderID: 42}, flywheel.InsertOpts{})
	for order := range 10 {
		insert(t, db, sendReceipt{OrderID: int64(order)}, want)
	}
	message := failure(t, func(tb testing.TB) { flywheeltest.RequireEnqueued(tb, db, sendReceipt{OrderID: 42}, want) })
	assert.True(t, strings.HasPrefix(message, lines(
		`no "send_receipt" job matches`,
		`  want  args {"order_id":42}   queue mail   priority 5`,
		`  found 11 jobs of this kind, the closest first:`,
		`    `+wanted+`  available  args {"order_id":42}   queue default`,
		`        queue: got default, want mail`,
		`        priority: got 100, want 5`,
		``,
	)), message)
	assert.True(t, strings.HasSuffix(message, "\n    and 1 more"), message)
}

// TestRequireEnqueuedShowsEveryWantedOption proves the want line has each option
// that is set. No job is read, so there is no twin for PostgreSQL.
func TestRequireEnqueuedShowsEveryWantedOption(t *testing.T) {
	t.Parallel()
	parent, at := "p1", time.Date(2026, 3, 2, 9, 0, 0, 0, time.UTC)
	db := flywheeltest.NewDB(t)
	assert.Equal(t, lines(
		`no "send_receipt" job was enqueued`,
		`  want  args {"order_id":42}   queue mail   priority 5   max_attempts 3   executor_class gpu   unique_key k1`+
			`   unique_active_key k2   parent p1   timeout 30s   schedule_at 2026-03-02 09:00:00 UTC   tags ["eu"]`+
			`   metadata {"tenant":"t1"}   request_id r1   on_end [{"on":"any","kind":"alert"}]`,
		`  the jobs table is empty`,
		theOpenTransactionHint,
	), failure(t, func(tb testing.TB) {
		flywheeltest.RequireEnqueued(tb, db, sendReceipt{OrderID: 42}, flywheel.InsertOpts{
			Queue: "mail", Priority: 5, MaxAttempts: 3, ExecutorClass: "gpu", UniqueKey: "k1", UniqueActiveKey: "k2",
			Parent: &parent, Timeout: 30 * time.Second, ScheduleAt: &at, Tags: []string{"eu"},
			Metadata: map[string]any{"tenant": "t1"}, RequestID: "r1",
			OnEnd: []flywheel.Continuation{{On: flywheel.EndAny, Kind: "alert"}},
		})
	}))
}

// TestRequireEnqueuedListsTenJobs proves a message stays readable: ten jobs at
// most, and args cut at 500 bytes, between characters.
func TestRequireEnqueuedListsTenJobs(t *testing.T) {
	t.Parallel()
	checkListsTenJobs(t, flywheeltest.NewDB(t))
}

func checkListsTenJobs(t *testing.T, db flywheel.Executor) {
	t.Helper()
	const jobs = 13
	body := `{"body":"` + strings.Repeat("é", 400) + `"}` // 811 bytes, an é across the 500th
	cut := `{"body":"` + strings.Repeat("é", 245) + `… (811 bytes)`
	ids := make([]string, jobs)
	for i := range ids {
		ids[i] = insert(t, db, anyJSON{"long", body}, flywheel.InsertOpts{})
	}
	shortest := insert(t, db, anyJSON{"short", `"x"`}, flywheel.InsertOpts{})

	wanted := []string{`no "long" job matches`, `  want  args {}`, `  found 13 jobs of this kind, the closest first:`}
	none := []string{`13 "long" jobs were enqueued, want none`}
	for i := range 10 {
		wanted = append(wanted,
			`    `+ids[jobs-1-i]+`  available  args `+cut+`   queue default`,
			`        args.body: got "`+strings.Repeat("é", 99)+`… (802 bytes), want no such key`)
		none = append(none, `    `+ids[i]+`  available  args `+cut+`   queue default`)
	}
	wanted = append(wanted, `    and 3 more`, `  jobs of other kinds: short (1)`, theOpenTransactionHint)
	assert.Equal(t, lines(wanted...), failure(t, func(tb testing.TB) {
		flywheeltest.RequireEnqueued(tb, db, anyJSON{"long", `{}`}, flywheel.InsertOpts{})
	}))
	assert.Equal(t, lines(append(none, `    and 3 more`)...), failure(t, func(tb testing.TB) {
		flywheeltest.RequireNotEnqueued[*longJob](tb, db)
	}))
	assert.Equal(t, shortest, flywheeltest.RequireEnqueued(t, db, anyJSON{"short", `"x"`}, flywheel.InsertOpts{}).ID)
}

// longJob is a pointer type of the kind TestRequireEnqueuedListsTenJobs enqueues,
// whose Kind reads the value and so can't be asked of a nil pointer.
type longJob struct{ prefix string }

// Kind names the kind.
func (j *longJob) Kind() string { return j.prefix + "long" }

// TestEnqueuedReturnsEveryJobOldestFirst proves Enqueued reads every job of the
// kind, past one page of the read behind it, in insert order, each in full with
// its args decoded, and none of another kind.
func TestEnqueuedReturnsEveryJobOldestFirst(t *testing.T) {
	t.Parallel()
	checkEnqueuedReturnsEveryJob(t, flywheeltest.NewDB(t))
}

func checkEnqueuedReturnsEveryJob(t *testing.T, db flywheel.Executor) {
	t.Helper()
	assert.Empty(t, flywheeltest.Enqueued[sendReceipt](t, db))

	const jobs = flywheel.MaxReadLimit + 1
	args := make([]sendReceipt, jobs)
	for i := range args {
		args[i] = sendReceipt{OrderID: int64(i)}
	}
	res, err := flywheel.InsertManyTyped(t.Context(), flywheel.NewClient(db), args,
		flywheel.InsertOpts{Queue: "mail", Tags: []string{"eu"}}, flywheel.BatchOpts{})
	require.NoError(t, err)
	insert(t, db, resizeImage{Path: "a.png"}, flywheel.InsertOpts{})

	got := flywheeltest.Enqueued[sendReceipt](t, db)
	require.Len(t, got, jobs)
	for i, job := range got {
		require.Equal(t, res.IDs[i], job.ID)
		require.Equal(t, args[i], job.Args)
	}
	assert.Equal(t, "mail", got[0].Queue)
	assert.Equal(t, []string{"eu"}, got[0].Tags)
	assert.JSONEq(t, `{"order_id":0}`, string(got[0].JobDetail.Args), "the stored args stay in reach")

	byPointer := flywheeltest.Enqueued[*sendReceipt](t, db)
	require.Len(t, byPointer, jobs)
	assert.Equal(t, args[1], *byPointer[1].Args)
	assert.Equal(t, args[1], *flywheeltest.RequireEnqueued(t, db, &args[1], flywheel.InsertOpts{}).Args)
}

// TestEnqueuedCountsEveryStateButDeleted proves a job counts whatever became of
// it, so a check still works after the job ran, until it is deleted.
func TestEnqueuedCountsEveryStateButDeleted(t *testing.T) {
	t.Parallel()
	checkEnqueuedStates(t, flywheeltest.NewDB(t))
}

func checkEnqueuedStates(t *testing.T, db flywheel.Executor) {
	t.Helper()
	ctx, args := t.Context(), sendReceipt{OrderID: 42}
	id := insert(t, db, args, flywheel.InsertOpts{})
	for _, state := range append(flywheel.NonTerminalStates(), flywheel.TerminalStates()...) {
		_, err := db.Exec(ctx, `UPDATE jobs SET state = $1 WHERE id = $2`, string(state), id)
		require.NoError(t, err)
		assert.Equal(t, string(state), flywheeltest.RequireEnqueued(t, db, args, flywheel.InsertOpts{}).State)
		assert.Len(t, flywheeltest.Enqueued[sendReceipt](t, db), 1)
		assert.Equal(t, lines(
			`a "send_receipt" job was enqueued, want none`,
			`    `+id+`  `+string(state)+`  args {"order_id":42}   queue default`,
		), failure(t, func(tb testing.TB) { flywheeltest.RequireNotEnqueued[sendReceipt](tb, db) }))
	}

	require.NoError(t, flywheel.DeleteJob(ctx, db, id))
	flywheeltest.RequireNotEnqueued[sendReceipt](t, db)
	assert.Empty(t, flywheeltest.Enqueued[sendReceipt](t, db))
	failure(t, func(tb testing.TB) { flywheeltest.RequireEnqueued(tb, db, args, flywheel.InsertOpts{}) })
}

// TestEnqueuedRefusesArgsThatDoNotDecode proves args their own type can't hold
// fail Enqueued, which shows them, and that such a job does not hide the one
// RequireEnqueued looks for.
func TestEnqueuedRefusesArgsThatDoNotDecode(t *testing.T) {
	t.Parallel()
	checkArgsThatDoNotDecode(t, flywheeltest.NewDB(t))
}

func checkArgsThatDoNotDecode(t *testing.T, db flywheel.Executor) {
	t.Helper()
	good := insert(t, db, sendReceipt{OrderID: 42}, flywheel.InsertOpts{})
	bad := insert(t, db, anyJSON{"send_receipt", `{"order_id":"forty"}`}, flywheel.InsertOpts{})

	assert.Equal(t, good, flywheeltest.RequireEnqueued(t, db, sendReceipt{OrderID: 42}, flywheel.InsertOpts{}).ID)
	message := failure(t, func(tb testing.TB) { flywheeltest.Enqueued[sendReceipt](tb, db) })
	first, rest, _ := strings.Cut(message, "\n")
	assert.Contains(t, first, "job "+bad+" has args that don't decode into flywheeltest_test.sendReceipt: json: cannot unmarshal string")
	assert.Equal(t, `  args {"order_id":"forty"}`, rest)
}

// TestRequireEnqueuedShowsArgsThatAreNotJSON proves a hand-written row is shown,
// not tripped over. PostgreSQL stores no such row, so this has no twin there.
func TestRequireEnqueuedShowsArgsThatAreNotJSON(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	id := insert(t, db, sendReceipt{OrderID: 42}, flywheel.InsertOpts{Tags: []string{"eu"}})
	_, err := db.Exec(t.Context(), `UPDATE jobs SET args = $1, metadata = $2 WHERE id = $3`, `{"order_id":42} 7`, `{`, id)
	require.NoError(t, err)
	assert.Equal(t, lines(
		`no "send_receipt" job matches`,
		`  want  args {"order_id":42}   metadata {"tenant":"t1"}`,
		`  found 1 job of this kind:`,
		`    `+id+`  available  args {"order_id":42} 7   queue default`,
		`        args: not valid JSON: invalid character '7' after top-level value`,
		`        metadata: not valid JSON: unexpected end of JSON input`,
		theOpenTransactionHint,
	), failure(t, func(tb testing.TB) {
		flywheeltest.RequireEnqueued(tb, db, sendReceipt{OrderID: 42}, flywheel.InsertOpts{Metadata: map[string]any{"tenant": "t1"}})
	}))
}

// noKind is args of no kind.
type noKind struct{}

// emptyKind is args whose kind is empty until a field is set.
type emptyKind struct{ Name string }

// Kind returns the name.
func (e emptyKind) Kind() string { return e.Name }

// unencodable is args JSON can't hold.
type unencodable struct{ C chan int }

// Kind names the kind.
func (unencodable) Kind() string { return "unencodable" }

// TestChecksRefuseWhatNoJobCanHave proves an args type that names no kind, or a
// value no job can carry, fails with what to change. Nothing is read, so there is
// no twin for PostgreSQL.
func TestChecksRefuseWhatNoJobCanHave(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	for _, tc := range []struct {
		name, message string
		check         func(tb testing.TB)
	}{
		{
			"no Kind method", "args type flywheeltest_test.noKind has no Kind() string method, which names the kind of job",
			func(tb testing.TB) { flywheeltest.Enqueued[noKind](tb, db) },
		},
		{
			"a Kind method on the pointer",
			"args type flywheeltest_test.longJob has no Kind() string method, but *flywheeltest_test.longJob does: use the pointer, as the code that enqueues the job must",
			func(tb testing.TB) { flywheeltest.RequireEnqueued(tb, db, longJob{}, flywheel.InsertOpts{}) },
		},
		{
			"an interface", "args type fmt.Stringer is an interface: use the type the job is enqueued with",
			func(tb testing.TB) { flywheeltest.RequireNotEnqueued[fmt.Stringer](tb, db) },
		},
		{
			"any", "args type interface {} is an interface: use the type the job is enqueued with",
			func(tb testing.TB) { flywheeltest.RequireEnqueued[any](tb, db, sendReceipt{}, flywheel.InsertOpts{}) },
		},
		{
			"an empty kind",
			"args type flywheeltest_test.emptyKind names an empty kind, which no job has: if its Kind reads a field, set the field, or use RequireEnqueued, which is given the args",
			func(tb testing.TB) { flywheeltest.Enqueued[emptyKind](tb, db) },
		},
		{
			"args JSON can't hold", "the args can't be stored as JSON, so no job has them: json: unsupported type: chan int",
			func(tb testing.TB) { flywheeltest.RequireEnqueued(tb, db, unencodable{}, flywheel.InsertOpts{}) },
		},
		{
			"metadata JSON can't hold", "want.Metadata can't be stored as JSON, so no job has it: json: unsupported value: NaN",
			func(tb testing.TB) {
				flywheeltest.RequireEnqueued(tb, db, sendReceipt{}, flywheel.InsertOpts{Metadata: map[string]any{"rate": math.NaN()}})
			},
		},
		{
			"a continuation's args JSON can't hold", "the args of want.OnEnd[0] can't be stored as JSON, so no job has them: json: unsupported type: chan int",
			func(tb testing.TB) {
				flywheeltest.RequireEnqueued(tb, db, sendReceipt{}, flywheel.InsertOpts{OnEnd: []flywheel.Continuation{{Args: unencodable{}}}})
			},
		},
		{
			"a continuation's args that are bytes of no JSON", "the args of want.OnEnd[1] can't be stored as JSON, so no job has them: " +
				"they are a []byte, which is taken as JSON, and isn't valid",
			func(tb testing.TB) {
				flywheeltest.RequireEnqueued(tb, db, sendReceipt{}, flywheel.InsertOpts{OnEnd: []flywheel.Continuation{{}, {Args: []byte("order 42")}}})
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) { assert.Equal(t, tc.message, failure(t, tc.check)) })
	}

	named := emptyKind{Name: "report"}
	insert(t, db, named, flywheel.InsertOpts{})
	assert.Equal(t, named, flywheeltest.RequireEnqueued(t, db, named, flywheel.InsertOpts{}).Args,
		"the args themselves name the kind, when there are any")
	var nobody *sendReceipt
	insert(t, db, anyJSON{"send_receipt", `null`}, flywheel.InsertOpts{})
	assert.Nil(t, flywheeltest.RequireEnqueued(t, db, nobody, flywheel.InsertOpts{}).Args)
}

// Args with a field that JSON leaves out, for TestRequireEnqueuedRefusesArgsJSONLeavesOut.
type (
	unexportedCoupon struct{ orderID string }
	untaggedCoupon   struct {
		OrderID string `json:"-"`
	}
	embeddedCoupon struct{ unexportedCoupon }
	optionalCoupon struct {
		Codes []string `json:"codes,omitempty"`
	}
	cachedCoupon struct {
		OrderID string `json:"order_id"`

		price int
	}
	writtenCoupon   struct{ orderID string }
	byPointerCoupon struct{ orderID string }
)

// Kind names the coupon kind.
func (unexportedCoupon) Kind() string { return "send_coupon" }

// Kind names the coupon kind.
func (untaggedCoupon) Kind() string { return "send_coupon" }

// Kind names the coupon kind.
func (optionalCoupon) Kind() string { return "send_coupon" }

// Kind names the coupon kind.
func (cachedCoupon) Kind() string { return "send_coupon" }

// Kind names a kind of its own.
func (writtenCoupon) Kind() string { return "written_coupon" }

// MarshalJSON decides itself what is stored.
func (writtenCoupon) MarshalJSON() ([]byte, error) { return []byte(`{}`), nil }

// Kind names a kind of its own.
func (byPointerCoupon) Kind() string { return "by_pointer_coupon" }

// MarshalJSON decides itself what is stored, when it is called: encoding/json
// calls it for a pointer only.
func (*byPointerCoupon) MarshalJSON() ([]byte, error) { return []byte(`{}`), nil }

// TestRequireEnqueuedRefusesArgsJSONLeavesOut proves args are refused when no
// field of theirs is stored though one is set: every such job looks alike, so a
// match would prove nothing. Args that lose nothing, or only a part, are not.
func TestRequireEnqueuedRefusesArgsJSONLeavesOut(t *testing.T) {
	t.Parallel()
	db := flywheeltest.NewDB(t)
	id := insert(t, db, unexportedCoupon{orderID: "WRONG"}, flywheel.InsertOpts{})
	leftOut := func(field, reason string) string {
		return "the args are stored as {}: field " + field + " is set, but JSON leaves it out because " + reason +
			", so its value can't be checked, and the worker would not receive it either"
	}
	assert.Equal(t, leftOut("unexportedCoupon.orderID", "it isn't exported"), failure(t, func(tb testing.TB) {
		flywheeltest.RequireEnqueued(tb, db, unexportedCoupon{orderID: "o2"}, flywheel.InsertOpts{})
	}))
	assert.Equal(t, leftOut("unexportedCoupon.orderID", "it isn't exported"), failure(t, func(tb testing.TB) {
		flywheeltest.RequireEnqueued(tb, db, &embeddedCoupon{unexportedCoupon{orderID: "o2"}}, flywheel.InsertOpts{})
	}))
	assert.Equal(t, leftOut("untaggedCoupon.OrderID", `its tag is json:"-"`), failure(t, func(tb testing.TB) {
		flywheeltest.RequireEnqueued(tb, db, untaggedCoupon{OrderID: "o2"}, flywheel.InsertOpts{})
	}))

	assert.Equal(t, id, flywheeltest.RequireEnqueued(t, db, unexportedCoupon{}, flywheel.InsertOpts{}).ID, "nothing is set")
	assert.Equal(t, id, flywheeltest.RequireEnqueued(t, db, optionalCoupon{Codes: []string{}}, flywheel.InsertOpts{}).ID,
		"an empty list is left out on purpose")
	written := insert(t, db, writtenCoupon{orderID: "o1"}, flywheel.InsertOpts{})
	assert.Equal(t, written, flywheeltest.RequireEnqueued(t, db, writtenCoupon{orderID: "o1"}, flywheel.InsertOpts{}).ID,
		"the type decides itself")
	byPointer := &byPointerCoupon{orderID: "o1"}
	written = insert(t, db, byPointer, flywheel.InsertOpts{})
	assert.Equal(t, written, flywheeltest.RequireEnqueued(t, db, byPointer, flywheel.InsertOpts{}).ID, "the type decides itself")
	assert.Equal(t, leftOut("byPointerCoupon.orderID", "it isn't exported"), failure(t, func(tb testing.TB) {
		flywheeltest.RequireEnqueued(tb, db, *byPointer, flywheel.InsertOpts{})
	}))
	cached := insert(t, db, cachedCoupon{OrderID: "o1", price: 1}, flywheel.InsertOpts{})
	assert.Equal(t, cached, flywheeltest.RequireEnqueued(t, db, cachedCoupon{OrderID: "o1", price: 2}, flywheel.InsertOpts{}).ID,
		"a field may be left out beside one that is stored")
}

// TestChecksReadArgsOfAnySize proves args are compared and decoded whole, past
// the size a read of one job leaves out by default.
func TestChecksReadArgsOfAnySize(t *testing.T) {
	t.Parallel()
	checkArgsOfAnySize(t, flywheeltest.NewDB(t))
}

func checkArgsOfAnySize(t *testing.T, db flywheel.Executor) {
	t.Helper()
	large := resizeImage{Path: strings.Repeat("a", 1<<20)}
	id := insert(t, db, large, flywheel.InsertOpts{})
	assert.Equal(t, id, flywheeltest.RequireEnqueued(t, db, large, flywheel.InsertOpts{}).ID)
	jobs := flywheeltest.Enqueued[resizeImage](t, db)
	require.Len(t, jobs, 1)
	assert.Len(t, jobs[0].Args.Path, 1<<20)
}

// TestChecksWorkInCleanup proves a check can run in a t.Cleanup, where the test's
// own context has ended.
func TestChecksWorkInCleanup(t *testing.T) {
	t.Parallel()
	checkInCleanup(t, flywheeltest.NewDB(t))
}

func checkInCleanup(t *testing.T, db flywheel.Executor) {
	t.Helper()
	insert(t, db, sendReceipt{OrderID: 42}, flywheel.InsertOpts{})
	t.Run("a test that checks as it ends", func(t *testing.T) {
		t.Cleanup(func() {
			flywheeltest.RequireEnqueued(t, db, sendReceipt{OrderID: 42}, flywheel.InsertOpts{})
			flywheeltest.RequireNotEnqueued[resizeImage](t, db)
			assert.Len(t, flywheeltest.Enqueued[sendReceipt](t, db), 1)
		})
	})
}

// TestChecksExplainAFailedRead proves a read the database refuses is reported as
// one, and that a SQLite transaction wrapped without its dialect says what to do.
func TestChecksExplainAFailedRead(t *testing.T) {
	t.Parallel()
	sqlDB := flywheeltest.NewSQLDB(t)
	db := flywheel.WrapSQL(sqlDB)
	id := insert(t, db, sendReceipt{OrderID: 42}, flywheel.InsertOpts{})

	tx, err := sqlDB.BeginTx(t.Context(), nil)
	require.NoError(t, err)
	defer func() { _ = tx.Rollback() }()
	message := failure(t, func(tb testing.TB) {
		flywheeltest.RequireEnqueued(tb, flywheel.WrapSQL(tx), sendReceipt{OrderID: 42}, flywheel.InsertOpts{})
	})
	first, rest, _ := strings.Cut(message, "\n")
	assert.Contains(t, first, "can't read job "+id+": flywheel: get job: ")
	assert.Equal(t, "  db is a SQLite connection, but it says it is PostgreSQL: wrap it with "+
		"flywheel.WrapSQL(conn, flywheel.WithDialect(flywheel.DialectSQLite))", rest)

	right := flywheel.WrapSQL(tx, flywheel.WithDialect(flywheel.DialectOfDB(sqlDB)))
	assert.Equal(t, id, flywheeltest.RequireEnqueued(t, right, sendReceipt{OrderID: 42}, flywheel.InsertOpts{}).ID)

	require.NoError(t, tx.Rollback())
	require.NoError(t, sqlDB.Close())
	assert.Equal(t, "can't read the jobs table: flywheel: query jobs: sql: database is closed", failure(t, func(tb testing.TB) { flywheeltest.RequireNotEnqueued[sendReceipt](tb, db) }))
}
