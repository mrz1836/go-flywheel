package core

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// The tests in this file prove that what the end of a job reads of a parent's children goes
// to that parent's own entries in jobs_parent_state, whatever the planner has been
// told of the table. That is what keeps a child's finalize from costing more as its
// group, or the rest of the table, grows. The PostgreSQL mirror is
// groups_probe_pg_test.go.

// The moments readsOfChildren has a database gather its statistics at.
const (
	statsNever  = "never"
	statsQuiet  = "before the group, when nothing was live"
	statsLive   = "while the group was live"
	statsFilled = "when the table was the group alone"
)

// childStatistics is every one of those moments.
func childStatistics() []string { return []string{statsNever, statsQuiet, statsLive, statsFilled} }

// readsOfChildren seeds a table in which one parent's children are a small part, with
// statistics gathered with analyze at the moment when says, runs the finalize of one of
// them and that of a parent which has something follow children it already has, and
// returns the statements that read a parent's children, with their values.
func readsOfChildren(t *testing.T, db *testDB, when, analyze string) []boundStatement {
	t.Helper()
	ctx := t.Context()
	d := driverForTest(t, db)
	// Two hundred past groups of a hundred, then a new one of a thousand, then jobs
	// that wait for something else. With much less, PostgreSQL reads the right index even
	// for a statement that leaves it the choice.
	var parentID string
	steps := []func(){
		func() { seedPlainJobs(t, db, 20_000, "succeeded", pastParentID(db)) },
		func() { parentID = seedWideGroup(t, db, 1000) },
	}
	if when == statsFilled {
		slices.Reverse(steps)
	}
	steps[0]()
	if when == statsQuiet || when == statsFilled {
		mustExec(t, db, analyze)
	}
	steps[1]()
	if when == statsLive {
		mustExec(t, db, analyze)
	}
	seedPlainJobs(t, db, 20_000, "available", "NULL")

	log := logBinds(t, db)
	finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "wide-parent"), Result{
		FollowUps: childFollowUps("wide.child", 1), OnChildrenEnd: []Continuation{{On: EndAny, Kind: "finalize"}},
	}, nil)
	finalizeJob(t, d, ctx, claimOneFrom(t, d, ctx, "wide-child"), Result{}, nil)
	var reads []boundStatement
	for _, s := range log.take() {
		if strings.HasPrefix(s.query, "SELECT") && strings.Contains(s.query, "parent_job_id") && slices.Contains(s.args, any(parentID)) {
			reads = append(reads, s)
		}
	}
	return reads
}

// seedPlainJobs writes n jobs in state on a queue nobody serves, in one statement.
// parent is the SQL of their parent's id, from the row's number seq.n.
func seedPlainJobs(t *testing.T, db Executor, n int, state, parent string) {
	t.Helper()
	id := `'` + state + `-' || n`
	if dialectOf(db) == DialectPostgres {
		id = `gen_random_uuid()`
	}
	at := time.Now()
	mustExec(t, db, `INSERT INTO jobs (id, parent_job_id, created_at, updated_at, scheduled_at, kind, queue, args, `+
		`state, attempt, max_attempts) SELECT `+id+`, `+parent+`, $1, $2, $3, 'plain', 'elsewhere', '{}', $4, 1, 3 FROM `+
		benchSeries(db, n), at, at, at, state)
}

// pastParentID is the SQL of a parent's id for every hundred rows of a series.
func pastParentID(db Executor) string {
	if dialectOf(db) == DialectPostgres {
		return `('00000000-0000-7000-8000-' || lpad((n / 100)::text, 12, '0'))::uuid`
	}
	return `'past-' || (n / 100)`
}

func TestReadsOfChildrenUseTheParentIndex(t *testing.T) {
	t.Parallel()
	for _, when := range childStatistics() {
		t.Run(when, func(t *testing.T) {
			t.Parallel()
			db := newDB(t)
			reads := readsOfChildren(t, db, when, `ANALYZE`)
			require.Len(t, reads, 2, "the parent's probe, as it ends itself, and the child's: SQLite locks no children")
			for _, read := range reads {
				assert.Equal(t, "SEARCH jobs USING INDEX jobs_parent_state (parent_job_id=? AND state=?)\n",
					sqlitePlan(t, db, read.query, read.args...), "one search, and no sort")
			}
		})
	}
}

// TestProbeFindsAChildInEveryLiveState proves the probe sees each live state, and no
// other.
func TestProbeFindsAChildInEveryLiveState(t *testing.T) {
	t.Parallel()
	probeStatesSuite(t, sqliteOpener)
}

// probeStatesSuite probes for the one child of a parent, in each state, on a database
// open builds.
func probeStatesSuite(t *testing.T, open dbOpener) {
	t.Helper()
	db := open(t)
	ctx := context.Background()
	for _, state := range append(NonTerminalStates(), TerminalStates()...) {
		parent := insertJob(t, db, jobRow{Kind: "probe.parent", State: string(StateSucceeded)})
		child := insertJob(t, db, jobRow{Kind: "probe.child", State: string(state), ParentJobID: &parent.ID})
		live, err := hasLiveChild(ctx, db, parent.ID)
		require.NoError(t, err)
		assert.Equal(t, !isTerminalStateString(string(state)), live, "a child that is %s", state)

		softDeleteJob(t, db, child.ID)
		live, err = hasLiveChild(ctx, db, parent.ID)
		require.NoError(t, err)
		assert.False(t, live, "a deleted child that was %s", state)
	}
}

// seedWideGroup enqueues a parent, which waits on the queue wide-parent, and
// children children of it on wide-child, and returns the parent's id.
func seedWideGroup(t *testing.T, db Executor, children int) string {
	t.Helper()
	parentID, err := Enqueue(t.Context(), NewClient(db), "wide.parent", []byte(`{}`), InsertOpts{Queue: "wide-parent"})
	require.NoError(t, err)
	items := make([]BatchItem, children)
	for i := range items {
		items[i] = BatchItem{Kind: "wide.child", Args: []byte(`{}`), Opts: InsertOpts{Queue: "wide-child", Parent: &parentID}}
	}
	_, err = InsertMany(t.Context(), NewClient(db), items, BatchOpts{})
	require.NoError(t, err)
	return parentID
}
