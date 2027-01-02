package core

import (
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests of ListLimitKeys: which keys it lists, what it says of each, and its pages. The PostgreSQL
// mirror is limit_list_pg_test.go.

// keysOf reads every page of ListLimitKeys, limit keys at a time.
func keysOf(t testing.TB, db Executor, name string, limit int) []LimitKeyInfo {
	t.Helper()
	return allKeysOf(t, db, LimitKeysParams{Name: name, Limit: limit})
}

// allKeysOf reads every page that p begins.
func allKeysOf(t testing.TB, db Executor, p LimitKeysParams) []LimitKeyInfo {
	t.Helper()
	var all []LimitKeyInfo
	for {
		page, err := ListLimitKeys(t.Context(), db, p)
		require.NoError(t, err)
		if p.Limit > 0 {
			require.LessOrEqual(t, len(page.Items), p.Limit)
		}
		all = append(all, page.Items...)
		if page.NextCursor == "" {
			return all
		}
		if p.Limit > 0 {
			require.Len(t, page.Items, p.Limit, "only the last page may be short")
		}
		p.Cursor = page.NextCursor
	}
}

// insertUnderLimit writes n jobs of key straight into state, held for reason when that is "held".
func insertUnderLimit(t testing.TB, db Executor, n int, key LimitKey, state JobState, reason HoldReason) {
	t.Helper()
	for range n {
		row := jobRow{Kind: "report", State: string(state), LimitName: &key.Name, LimitKey: &key.Key}
		if state == StateHeld {
			row.HoldReason, row.HeldAt = new(string(reason)), new(time.Now())
			if reason == HoldDue {
				row.HoldUntil = new(time.Now().Add(time.Hour))
			}
		}
		insertJob(t, db, row)
	}
}

func TestListLimitKeys(t *testing.T) {
	t.Parallel()
	listedKeysSuite(t, sqliteOpener)
}

// listedKeysSuite lists the keys that have a job with a place, or one that waits for a place, and says of
// each how many, the rule it goes by and where that comes from.
func listedKeysSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	page, err := ListLimitKeys(ctx, db, LimitKeysParams{Name: "customer"})
	require.NoError(t, err)
	assert.Equal(t, LimitKeysPage{Items: []LimitKeyInfo{}}, page, "a list is never null")

	key := func(k string) LimitKey { return LimitKey{Name: "customer", Key: k} }
	insertUnderLimit(t, db, 1, key(""), StateAvailable, "")
	insertUnderLimit(t, db, 2, key("a"), StateHeld, HoldLimit)
	for _, state := range []JobState{StateAvailable, StateRunning, StateRetryable, StateScheduled} {
		insertUnderLimit(t, db, 1, key("b"), state, "")
	}
	insertUnderLimit(t, db, 3, key("b"), StateHeld, HoldLimit)
	insertUnderLimit(t, db, 1, key("b"), StateHeld, HoldDue)
	insertUnderLimit(t, db, 1, key("due"), StateHeld, HoldDue)
	insertUnderLimit(t, db, 1, key("paused"), StatePaused, "")
	insertUnderLimit(t, db, 1, key("finished"), StateSucceeded, "")
	insertUnderLimit(t, db, 1, key("z"), StateRunning, "")
	insertUnderLimit(t, db, 1, LimitKey{Name: "another", Key: "x"}, StateRunning, "")
	deleted := insertJob(t, db, jobRow{Kind: "report", State: string(StateAvailable), LimitName: new("customer"), LimitKey: new("deleted")})
	softDeleteJob(t, db, deleted.ID)

	paced, lifted, one := LimitRule{Rate: 1, Interval: time.Hour}, LimitRule{}, LimitRule{MaxConcurrent: 1}
	declare(t, db, "customer", paced)
	require.NoError(t, SetKeyLimit(ctx, db, "customer", "a", &one))
	require.NoError(t, SetKeyLimit(ctx, db, "customer", "z", &lifted))
	ahead, ago := time.Now().Add(30*time.Minute).UTC().Truncate(time.Microsecond), time.Now().Add(-time.Minute)
	for k, next := range map[string]time.Time{"": ago, "a": ahead, "b": ahead, "z": ahead} {
		mustExec(t, db, `INSERT INTO job_keys (name, key, next_at, updated_at) VALUES ('customer', $1, $2, $3)`, k, next, ago)
	}
	got := keysOf(t, db, "customer", 0)
	for i := range got {
		if got[i].NextStart != nil {
			assert.Equal(t, time.UTC, got[i].NextStart.Location())
		}
		require.NotNil(t, got[i].UpdatedAt, "when its rule was set")
		assert.WithinDuration(t, time.Now(), *got[i].UpdatedAt, time.Minute)
		got[i].UpdatedAt = nil
	}
	assert.Equal(t, []LimitKeyInfo{
		{Key: "", Rule: paced, Source: LimitSourceDeclared, InUse: JobCount{N: 1}},
		{Key: "a", Rule: one, Source: LimitSourceKeyOverride, Held: JobCount{N: 2}},
		{Key: "b", Rule: paced, Source: LimitSourceDeclared, InUse: JobCount{N: 4}, Held: JobCount{N: 3}, NextStart: &ahead},
		{Key: "z", Rule: lifted, Source: LimitSourceKeyOverride, Unlimited: true, InUse: JobCount{N: 1}},
	}, got)

	require.NoError(t, SetLimit(ctx, db, "customer", &LimitRule{MaxConcurrent: 4}))
	got = keysOf(t, db, "customer", 0)
	assert.Equal(t, LimitSourceOverride, got[2].Source)
	assert.Nil(t, got[2].NextStart, "the rule in force has no rate")
	got = keysOf(t, db, "another", 0)
	assert.Equal(t, []LimitKeyInfo{{Key: "x", Unlimited: true, InUse: JobCount{N: 1}}}, got, "no rule, no limit")
}

func TestOverriddenLimitKeys(t *testing.T) {
	t.Parallel()
	overriddenKeysSuite(t, sqliteOpener)
}

// overriddenKeysSuite lists the keys that have a rule of their own, in use or not, page by page, and reads
// some keys alone. The list of the limits counts them, and has none of them.
func overriddenKeysSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	all := LimitRule{MaxConcurrent: 9}
	declare(t, db, "customer", all)
	declare(t, db, "zebra", all)
	want := make([]string, 120)
	for i := range want {
		want[i] = fmt.Sprintf("%c%03d", "aZé_"[i%4], i)
		want[i] = strings.ToValidUTF8(want[i], "u")
		require.NoError(t, SetKeyLimit(ctx, db, "customer", want[i], &LimitRule{MaxConcurrent: 1 + i}))
	}
	rules := map[string]int{}
	for i, key := range want {
		rules[key] = 1 + i
	}
	slices.Sort(want)
	require.NoError(t, SetLimit(ctx, db, "customer", &LimitRule{MaxConcurrent: 3}))
	require.NoError(t, SetKeyLimit(ctx, db, "zebra", "a", &LimitRule{}))
	insertUnderLimit(t, db, 2, LimitKey{Name: "customer", Key: want[7]}, StateRunning, "")
	insertUnderLimit(t, db, 1, LimitKey{Name: "customer", Key: want[7]}, StateHeld, HoldLimit)
	insertUnderLimit(t, db, 1, LimitKey{Name: "customer", Key: "plain"}, StateRunning, "")

	limits, err := ListLimits(ctx, db)
	require.NoError(t, err)
	require.Len(t, limits, 2, "an entry for each name, and for no key")
	assert.EqualValues(t, 120, limits[0].KeyOverrides)
	assert.Equal(t, LimitSourceOverride, limits[0].Source)
	assert.EqualValues(t, 1, limits[1].KeyOverrides)

	for _, limit := range []int{0, 1, 7, 60, 120, 200} {
		got := allKeysOf(t, db, LimitKeysParams{Name: "customer", Overridden: true, Limit: limit})
		require.Len(t, got, len(want), "%d at a time", limit)
		for i, k := range got {
			require.Equal(t, want[i], k.Key, "%d at a time", limit)
			require.Equal(t, LimitRule{MaxConcurrent: rules[k.Key]}, k.Rule)
			require.Equal(t, LimitSourceKeyOverride, k.Source)
			require.Equal(t, i == 7, k.InUse.N == 2 && k.Held.N == 1)
			require.NotNil(t, k.UpdatedAt)
		}
	}
	for _, name := range []string{"nobody", "zebras"} {
		page, err := ListLimitKeys(ctx, db, LimitKeysParams{Name: name, Overridden: true})
		require.NoError(t, err)
		assert.Equal(t, LimitKeysPage{Items: []LimitKeyInfo{}}, page)
	}

	for key, tc := range map[LimitKey]LimitKeyInfo{
		{Name: "customer", Key: want[7]}:      {Key: want[7], Rule: LimitRule{MaxConcurrent: rules[want[7]]}, Source: LimitSourceKeyOverride, InUse: JobCount{N: 2}, Held: JobCount{N: 1}},
		{Name: "customer", Key: "plain"}:      {Key: "plain", Rule: LimitRule{MaxConcurrent: 3}, Source: LimitSourceOverride, InUse: JobCount{N: 1}},
		{Name: "customer", Key: "not in use"}: {Key: "not in use", Rule: LimitRule{MaxConcurrent: 3}, Source: LimitSourceOverride},
		{Name: "customer"}:                    {Rule: LimitRule{MaxConcurrent: 3}, Source: LimitSourceOverride},
		{Name: "zebra", Key: "a"}:             {Key: "a", Source: LimitSourceKeyOverride, Unlimited: true},
		{Name: "zebra", Key: "b"}:             {Key: "b", Rule: all, Source: LimitSourceDeclared},
		{Name: "nobody", Key: "b"}:            {Key: "b", Unlimited: true},
	} {
		got, err := GetLimitKey(ctx, db, key)
		require.NoError(t, err)
		assert.Equal(t, tc.Source != "", got.UpdatedAt != nil, "%v", key)
		got.UpdatedAt = nil
		assert.Equal(t, tc, got, "%v", key)
	}
	for field, key := range map[string]LimitKey{"name": {Key: "a"}, "key": {Name: "customer", Key: strings.Repeat("x", 257)}} {
		_, err := GetLimitKey(ctx, db, key)
		var refused *ValidationError
		require.ErrorAs(t, err, &refused)
		assert.Equal(t, field, refused.Field)
	}
}

func TestLimitKeysPageByPage(t *testing.T) {
	t.Parallel()
	pagedKeysSuite(t, sqliteOpener)
}

// pagedKeysSuite reads 450 keys in pages of several sizes, each key once and in the order of their
// bytes, while a key before the page goes and another comes.
func pagedKeysSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db, ctx := open(t), t.Context()
	want := []string{""}
	insertUnderLimit(t, db, 1, LimitKey{Name: "customer"}, StateHeld, HoldLimit)
	for i := range 449 {
		k := fmt.Sprintf("%c%d", "aZé_"[i%4:][0], i)
		if !slices.Contains(want, k) {
			want = append(want, strings.ToValidUTF8(k, "u"))
		}
		insertUnderLimit(t, db, 1, LimitKey{Name: "customer", Key: want[len(want)-1]}, []JobState{StateHeld, StateAvailable}[i%2], HoldLimit)
	}
	slices.Sort(want)
	names := func(keys []LimitKeyInfo) []string {
		out := make([]string, len(keys))
		for i, k := range keys {
			out[i] = k.Key
		}
		return out
	}
	for _, limit := range []int{1, 7, 200} {
		assert.Equal(t, want, names(keysOf(t, db, "customer", limit)), "%d at a time", limit)
	}
	page, err := ListLimitKeys(ctx, db, LimitKeysParams{Name: "customer"})
	require.NoError(t, err)
	assert.Len(t, page.Items, 50, "the default")
	page, err = ListLimitKeys(ctx, db, LimitKeysParams{Name: "customer", Limit: 5000})
	require.NoError(t, err)
	assert.Len(t, page.Items, MaxReadLimit)

	first, err := ListLimitKeys(ctx, db, LimitKeysParams{Name: "customer", Limit: 10})
	require.NoError(t, err)
	mustExec(t, db, `UPDATE jobs SET state = 'succeeded', hold_reason = NULL, held_at = NULL WHERE limit_key = $1`, first.Items[9].Key)
	insertUnderLimit(t, db, 1, LimitKey{Name: "customer", Key: " before them all"}, StateAvailable, "")
	next, err := ListLimitKeys(ctx, db, LimitKeysParams{Name: "customer", Limit: 10, Cursor: first.NextCursor})
	require.NoError(t, err)
	assert.Equal(t, want[10:20], names(next.Items), "the page goes on by the key, and not by a count")

	for name, tc := range map[string]struct {
		p     LimitKeysParams
		field string
	}{
		"no name":                   {LimitKeysParams{}, "name"},
		"a long name":               {LimitKeysParams{Name: strings.Repeat("x", 257)}, "name"},
		"a broken cursor":           {LimitKeysParams{Name: "customer", Cursor: "x"}, "cursor"},
		"a cursor of another limit": {LimitKeysParams{Name: "another", Cursor: first.NextCursor}, "cursor"},
	} {
		_, err := ListLimitKeys(ctx, db, tc.p)
		var refused *ValidationError
		require.ErrorAs(t, err, &refused, name)
		assert.Equal(t, tc.field, refused.Field, name)
	}
}

func TestLimitKeyCountsStop(t *testing.T) {
	t.Parallel()
	cappedCountsSuite(t, sqliteOpener)
}

// cappedCountsSuite has a key with exactly as many held jobs as are counted, and one with one more.
func cappedCountsSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	for key, n := range map[string]int{"exact": DefaultCountCap, "more": DefaultCountCap + 1} {
		query := `WITH RECURSIVE s(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM s WHERE i < $1)`
		mustExec(t, db, query+`
			INSERT INTO jobs (id, created_at, updated_at, scheduled_at, kind, queue, args, state, max_attempts, tags, metadata, executor_class,
				limit_name, limit_key, hold_reason, held_at)
			SELECT $2 || i, $3, $4, $5, 'report', 'q', '{}', 'held', 25, '[]', '{}', '', 'customer', $6, 'limit', $7 FROM s`,
			n, key+"-", time.Now(), time.Now(), time.Now(), key, time.Now())
	}
	got := keysOf(t, db, "customer", 0)
	require.Len(t, got, 2)
	assert.Equal(t, JobCount{N: DefaultCountCap}, got[0].Held)
	assert.Equal(t, JobCount{N: DefaultCountCap, Capped: true}, got[1].Held)
}
