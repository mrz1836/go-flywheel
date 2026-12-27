package core

import (
	"context"
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file give the Args of a FollowUp and of a Continuation as bytes, as
// BatchItem.Args and Enqueue take them: JSON that is encoded already. The PostgreSQL mirror is
// args_bytes_pg_test.go. Bytes that are no JSON are refused as any args that can't be stored
// (refusedResultSuite, TestArgsThatAreNoJSONAreRefused).

func TestArgsGivenAsBytesAreJSON(t *testing.T) {
	t.Parallel()
	argsBytesSuite(t, sqliteOpener)
}

// argsBytesSuite stores each form of args in every place that takes any, and reads what a
// worker would be given.
func argsBytesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	invoice := []byte(` { "invoice": 9007199254740993, "note": "a < b" } `)
	for name, tc := range map[string]struct {
		args any
		want string
	}{
		"JSON":                  {invoice, `{"invoice":9007199254740993,"note":"a < b"}`},
		"JSON, as RawMessage":   {json.RawMessage(invoice), `{"invoice":9007199254740993,"note":"a < b"}`},
		"no object":             {[]byte(`[1,2]`), `[1,2]`},
		"null":                  {[]byte(`null`), `null`},
		"nil bytes":             {[]byte(nil), `{}`},
		"no bytes":              {[]byte{}, `{}`},
		"a value to encode":     {map[string][]byte{"data": []byte("abc")}, `{"data":"YWJj"}`},
		"a string, not of JSON": {"plain", `"plain"`},
	} {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			db := open(t)
			ctx := t.Context()
			next := []Continuation{{On: EndAny, Kind: "after", Args: tc.args}}
			stored := func(source string) string {
				followers := followersOf(t, db, source)
				require.Len(t, followers, 1)
				return string(followers[0].Args)
			}

			parent := insertFollowed(t, db, "parent")
			endFollowed(t, db, Result{
				FollowUps: []FollowUp{{Kind: "child", Args: tc.args, Parent: true, OnEnd: next}}, OnChildrenEnd: next,
			}, nil)
			children := loadJobs(t, db, "parent_job_id = $1", parent)
			require.Len(t, children, 1)
			assert.JSONEq(t, tc.want, string(children[0].Args), "a follow-up's")
			require.NoError(t, CancelJob(ctx, db, children[0].ID))
			assert.JSONEq(t, tc.want, stored(children[0].ID), "a follow-up's OnEnd")
			assert.JSONEq(t, tc.want, stored(parent), "a result's OnChildrenEnd")

			single := insertFollowed(t, db, "single", next...)
			require.NoError(t, CancelJob(ctx, db, single))
			assert.JSONEq(t, tc.want, stored(single), "an insert's OnEnd")

			batch := mustInsertBatch(t, db, BatchSpec{Items: leaves(1), OnEnd: next})
			require.NoError(t, CancelJob(ctx, db, batch.IDs[0]))
			assert.JSONEq(t, tc.want, stored(batch.BatchID), "a batch's OnEnd")
		})
	}

	t.Run("a kind's own list keeps none of the caller's bytes", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		args := []byte(`{"invoice":1}`)
		reg := workerRegistry(listWorker{kind: "charge", defaults: InsertOpts{OnEnd: []Continuation{{On: EndAny, Kind: "after", Args: args}}}})
		args[len(args)-2] = '2'
		id, err := Enqueue(t.Context(), NewClientWithOptions(db, ClientOpts{Registry: reg}), "charge", nil, InsertOpts{})
		require.NoError(t, err)
		require.NoError(t, CancelJob(t.Context(), db, id))
		assert.JSONEq(t, `{"invoice":1}`, string(followersOf(t, db, id)[0].Args))
	})

	t.Run("untyped nil passes the args on, and nil bytes don't", func(t *testing.T) {
		t.Parallel()
		db := open(t)
		id := insertFollowed(t, db, "charge", Continuation{On: EndAny, Kind: "same"}, Continuation{On: EndAny, Kind: "none", Args: []byte(nil)})
		require.NoError(t, CancelJob(t.Context(), db, id))
		got := map[string]string{}
		for _, f := range followersOf(t, db, id) {
			got[f.Kind] = string(compactJSON(t, []byte(f.Args)))
		}
		assert.Equal(t, map[string]string{"same": `{"invoice":7}`, "none": `{}`}, got)
	})
}

// TestArgsThatAreNoJSONAreRefused gives bytes that are no JSON to each call that takes a list.
// A worker's result is refused in refusedResultSuite.
func TestArgsThatAreNoJSONAreRefused(t *testing.T) {
	t.Parallel()
	db := newDB(t)
	log := logBinds(t, db)
	list := []Continuation{{On: EndAny, Kind: "after", Args: []byte("invoice 7")}}
	_, insertErr := Enqueue(t.Context(), NewClient(db), "charge", nil, InsertOpts{OnEnd: list})
	_, batchErr := InsertBatch(t.Context(), NewClient(db), BatchSpec{Items: leaves(1), OnEnd: list})
	for name, err := range map[string]error{"Enqueue": insertErr, "InsertBatch": batchErr} {
		assertInvalid(t, err, "on_end")
		assert.Contains(t, err.Error(), "entry 0 has Args that can't be encoded: they are a []byte, which is taken as JSON, and isn't valid", name)
	}
	assert.Empty(t, log.take(), "nothing was sent")
	assert.Panics(t, func() { workerRegistry(listWorker{kind: "charge", defaults: InsertOpts{OnEnd: list}}) }, "Register")

	// The worker finds what it was sent.
	ran := make(chan string, 1)
	reg := NewRegistry()
	Register(reg, stampTestWorker{kind: "after", fn: func(_ context.Context, job *Job[json.RawMessage]) (Result, error) {
		ran <- string(job.Args)
		return Result{}, nil
	}})
	id := insertFollowed(t, db, "charge", Continuation{On: EndAny, Kind: "after", Args: []byte(`{"invoice":7}`)})
	require.NoError(t, CancelJob(t.Context(), db, id))
	require.NoError(t, rwRunner(t, db, reg, func(c *RunnerConfig) { c.Queues = []string{"followed"} }).RunUntilIdle(t.Context()))
	assert.JSONEq(t, `{"invoice":7}`, <-ran)
}
