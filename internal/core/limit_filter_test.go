package core

import (
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of the job filters by limit and by the reason of a hold: what each matches, in a list, a
// count and a bulk action alike. The PostgreSQL mirror is limit_filter_pg_test.go, and limit_plan_test.go
// has their plans.

func TestJobsAreFoundByTheirLimit(t *testing.T) {
	t.Parallel()
	limitFilterSuite(t, sqliteOpener)
}

// limitFilterSuite seeds jobs under several limits in several states, and asks for them by each
// filter.
func limitFilterSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	name := map[string]string{} // of each job, by its id
	seed := func(what string, limit LimitKey, state JobState, reason HoldReason) {
		row := jobRow{Kind: "report", State: string(state)}
		if limit.limited() {
			row.LimitName, row.LimitKey = &limit.Name, &limit.Key
		}
		if state == StateHeld {
			row.HoldReason, row.HeldAt = new(string(reason)), new(time.Now())
		}
		if isTerminalStateString(string(state)) {
			row.FinalizedAt = new(time.Now())
		}
		name[insertJob(t, db, row).ID] = what
	}
	a, b := LimitKey{Name: "customer", Key: "a"}, LimitKey{Name: "customer", Key: "b"}
	whole, mail := LimitKey{Name: "customer"}, LimitKey{Name: "mail-api", Key: "a"}
	seed("a waits", a, StateHeld, HoldLimit)
	seed("a later", a, StateHeld, HoldDue)
	seed("a ready", a, StateAvailable, "")
	seed("a runs", a, StateRunning, "")
	seed("a paused", a, StatePaused, "")
	seed("a done", a, StateSucceeded, "")
	seed("b waits", b, StateHeld, HoldLimit)
	seed("no key", whole, StateHeld, HoldLimit)
	seed("mail a", mail, StateHeld, HoldDue)
	seed("no limit", LimitKey{}, StateAvailable, "")
	ofA := []string{"a waits", "a later", "a ready", "a runs", "a paused", "a done"}

	for _, tc := range []struct {
		what string
		q    JobQuery
		want []string
	}{
		{"one key", JobQuery{LimitKeys: []LimitKey{a}}, ofA},
		{"an empty key is what it is on a job", JobQuery{LimitKeys: []LimitKey{whole}}, []string{"no key"}},
		{"a name, whatever the key", JobQuery{LimitNames: []string{"customer"}}, append(slices.Clone(ofA), "b waits", "no key")},
		{"any of two names", JobQuery{LimitNames: []string{"customer", "mail-api"}, HoldReasons: []HoldReason{HoldDue}}, []string{"a later", "mail a"}},
		{"a name that nobody gives", JobQuery{LimitNames: []string{"custmer"}}, nil},
		{"a name and a key are both asked for", JobQuery{LimitNames: []string{"mail-api"}, LimitKeys: []LimitKey{a}}, nil},
		{"any of two", JobQuery{LimitKeys: []LimitKey{b, mail}}, []string{"b waits", "mail a"}},
		{"a key that nobody has", JobQuery{LimitKeys: []LimitKey{{Name: "customer", Key: "c"}}}, nil},
		{"held for its limit", JobQuery{HoldReasons: []HoldReason{HoldLimit}}, []string{"a waits", "b waits", "no key"}},
		{"held for its time", JobQuery{HoldReasons: []HoldReason{HoldDue}}, []string{"a later", "mail a"}},
		{"held", JobQuery{HoldReasons: []HoldReason{HoldLimit, HoldDue, HoldLimit}}, []string{"a waits", "a later", "b waits", "no key", "mail a"}},
		{"both", JobQuery{LimitKeys: []LimitKey{a}, HoldReasons: []HoldReason{HoldLimit}}, []string{"a waits"}},
		{"with the state of a hold", JobQuery{LimitKeys: []LimitKey{a}, States: []JobState{StateHeld}}, []string{"a waits", "a later"}},
		{"with a place", JobQuery{LimitNames: []string{"customer"}, States: []JobState{StateRunning, StateAvailable}}, []string{"a ready", "a runs"}},
		{"running", JobQuery{LimitKeys: []LimitKey{a}, States: []JobState{StateRunning}}, []string{"a runs"}},
		{"live and finished", JobQuery{LimitKeys: []LimitKey{a}, States: []JobState{StatePaused, StateSucceeded}}, []string{"a paused", "a done"}},
		{"no finished job is held", JobQuery{HoldReasons: []HoldReason{HoldLimit}, States: []JobState{StateSucceeded}}, nil},
		{"with a kind", JobQuery{LimitKeys: []LimitKey{a}, Kinds: []string{"other"}}, nil},
	} {
		t.Run(tc.what, func(t *testing.T) {
			sorts := []JobSort{JobSortNewest, JobSortOldest}
			if len(tc.q.States) > 0 && !hasFinished(tc.q.States) {
				sorts = append(sorts, JobSortScheduled)
			}
			for _, sortBy := range sorts {
				q, got := tc.q, []string(nil)
				q.Sort, q.Limit = sortBy, 2
				for more := true; more; {
					page, err := QueryJobs(ctx, db, q)
					require.NoError(t, err)
					for _, job := range page.Items {
						got = append(got, name[job.ID])
					}
					q.Cursor, more = page.NextCursor, page.NextCursor != ""
				}
				assert.ElementsMatch(t, tc.want, got, sortBy)
			}
			count, err := CountJobs(ctx, db, tc.q)
			require.NoError(t, err)
			assert.EqualValues(t, len(tc.want), count.N)
			preview, err := BulkJobs(ctx, db, BulkSpec{Query: tc.q, Action: BulkCancel, DryRun: true})
			require.NoError(t, err)
			assert.EqualValues(t, len(tc.want), preview.Matched)
		})
	}
	finished, err := QueryJobs(ctx, db, JobQuery{LimitNames: []string{"customer"}, States: TerminalStates(), Sort: JobSortFinished})
	require.NoError(t, err)
	require.Len(t, finished.Items, 1)
	assert.Equal(t, "a done", name[finished.Items[0].ID])

	var unset string // as when a program forgot to read whose jobs it is to cancel
	res, err := BulkJobs(ctx, db, BulkSpec{Query: JobQuery{LimitKeys: []LimitKey{{Name: "customer", Key: unset}}}, Action: BulkCancel})
	require.NoError(t, err)
	assert.EqualValues(t, 1, res.Changed, "the job without a key, and no customer's")
	res, err = BulkJobs(ctx, db, BulkSpec{Query: JobQuery{LimitKeys: []LimitKey{a}}, Action: BulkCancel})
	require.NoError(t, err)
	assert.EqualValues(t, 4, res.Changed, "but for the running one and the finished one")
	assert.Equal(t, map[string]int{"held:limit": 1}, statesOf(t, db, b), "another key's job stays")

	for field, q := range map[string]JobQuery{
		"limit_names":  {LimitNames: []string{"customer", ""}},
		"limit_keys":   {LimitKeys: []LimitKey{a, {Key: "a"}}},
		"hold_reasons": {HoldReasons: []HoldReason{"full"}},
	} {
		_, err := QueryJobs(ctx, db, q)
		var refused *ValidationError
		require.ErrorAs(t, err, &refused)
		assert.Equal(t, field, refused.Field)
		_, err = BulkJobs(ctx, db, BulkSpec{Query: q, Action: BulkCancel})
		require.ErrorAs(t, err, &refused)
		assert.Equal(t, field, refused.Field)
	}
	names, keys := make([]string, MaxReadLimit+1), make([]LimitKey, MaxReadLimit+1)
	for i := range names {
		names[i], keys[i] = "customer", LimitKey{Name: "customer", Key: strconv.Itoa(i)}
	}
	for say, q := range map[string]JobQuery{
		`limit_names has "customer=42", and a name has no "=" in it: limit_keys finds`: {LimitNames: []string{"customer=42"}},
		`limit_keys has "customer=42" for a name`:                                      {LimitKeys: []LimitKey{{Name: "customer=42"}}},
		"limit_names has more than 200 entries":                                        {LimitNames: names},
		"limit_keys has more than 200 entries":                                         {LimitKeys: keys},
	} {
		_, err = QueryJobs(ctx, db, q)
		require.ErrorContains(t, err, say)
		_, err = BulkJobs(ctx, db, BulkSpec{Query: q, Action: BulkCancel, DryRun: true})
		require.ErrorContains(t, err, say)
	}
	all, err := CountJobs(ctx, db, JobQuery{LimitNames: names[1:], LimitKeys: keys[1:]})
	require.NoError(t, err, "as many as there may be")
	assert.Zero(t, all.N)
	_, err = QueryJobs(ctx, db, JobQuery{LimitKeys: []LimitKey{{}}})
	require.ErrorContains(t, err, "without a name")
	_, err = QueryJobs(ctx, db, JobQuery{LimitNames: []string{""}})
	require.ErrorContains(t, err, "empty name")
}
