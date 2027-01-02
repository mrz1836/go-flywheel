package core

import (
	"context"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/require"
)

// The tests read and write rows through these helpers and plain SQL, never a
// query builder. A loader reads with the runtime's own column lists and
// scanners, so a test cannot read a column differently from the runtime; an
// inserter applies the defaults the runtime's own inserts apply, and writes
// every column of the row. Statements use $n placeholders, as the runtime's
// do, and state their soft-delete scope: a read of live jobs says
// deleted_at IS NULL.

// mustExec runs query on ex, fails the test on an error, and returns the rows
// it affected.
func mustExec(t testing.TB, ex Executor, query string, args ...any) int64 {
	t.Helper()
	n, err := ex.Exec(context.Background(), query, args...)
	require.NoError(t, err, query)
	return n
}

// queryInt runs query, which selects one integer (a count, a sum, a flag), on
// ex and returns it, failing the test on an error or a missing row.
func queryInt(t testing.TB, ex Executor, query string, args ...any) int64 {
	t.Helper()
	var n int64
	require.NoError(t, ex.QueryRow(context.Background(), query, args...).Scan(&n), query)
	return n
}

// countRows counts the rows of from: a table and, after it, any WHERE the
// count needs, its placeholders binding args. A count of live jobs states
// deleted_at IS NULL: countRows(t, db, "jobs WHERE kind = $1 AND deleted_at IS NULL", kind).
func countRows(t testing.TB, ex Executor, from string, args ...any) int64 {
	t.Helper()
	return queryInt(t, ex, "SELECT count(*) FROM "+from, args...)
}

// queryStringList runs query, which selects one text column, on ex and returns
// every value it reads, failing the test on an error.
func queryStringList(t testing.TB, ex Executor, query string, args ...any) []string {
	t.Helper()
	out, err := queryStrings(context.Background(), ex, query, args...)
	require.NoError(t, err, query)
	return out
}

// allJobColumns are every column of jobs a jobRow holds, in the order
// jobRowDest scans them: the columns an insert writes (insertJobColumns, and the
// expiry), then the four a claim and a finalize write, then the job's limit and its
// hold. The runtime itself never reads a whole job, so this is the one column list
// the tests keep of their own.
const allJobColumns = insertJobColumns + `, expires_at, leased_until, lease_token, finalized_at, on_children_end, ` +
	`limit_name, limit_key, hold_reason, hold_until, held_at`

// jobRowDest returns where a row selected as allJobColumns scans to: r's
// fields, in the list's order. An id scans into a string, so a uuid id reads as
// its text, and each JSON column as the bytes stored, nil when NULL.
func jobRowDest(r *jobRow) []any {
	return []any{
		&r.ID, &r.CreatedAt, &r.UpdatedAt, (*[]byte)(&r.Metadata), &r.Kind, &r.Queue, (*[]byte)(&r.Args),
		&r.Priority, &r.State, &r.Attempt, &r.MaxAttempts, &r.TimeoutMs, &r.ScheduledAt,
		&r.UniqueKey, &r.UniqueActiveKey, &r.ParentJobID, &r.ExecutorClass, (*[]byte)(&r.Tags),
		(*[]byte)(&r.OnEnd), &r.SourceJobID, &r.ExpiresAt, &r.LeasedUntil, &r.LeaseToken, &r.FinalizedAt, (*[]byte)(&r.OnChildrenEnd),
		&r.LimitName, &r.LimitKey, &r.HoldReason, &r.HoldUntil, &r.HeldAt,
	}
}

// jobRowArgs lists r's fields in allJobColumns' order.
func jobRowArgs(r *jobRow) []any {
	return append(insertArgs(r), r.ExpiresAt, r.LeasedUntil, r.LeaseToken, r.FinalizedAt, r.OnChildrenEnd,
		r.LimitName, deref(r.LimitKey), r.HoldReason, r.HoldUntil, r.HeldAt)
}

// findJob reads job id unless it is soft-deleted. A missing job is
// sql.ErrNoRows.
func findJob(ctx context.Context, ex Executor, id string) (jobRow, error) {
	var r jobRow
	err := ex.QueryRow(ctx, `SELECT `+allJobColumns+` FROM jobs WHERE id = $1 AND deleted_at IS NULL`, id).
		Scan(jobRowDest(&r)...)
	return r, err
}

// findJobIncludingDeleted reads job id, soft-deleted or not. A missing job is
// sql.ErrNoRows.
func findJobIncludingDeleted(ctx context.Context, ex Executor, id string) (jobRow, error) {
	var r jobRow
	err := ex.QueryRow(ctx, `SELECT `+allJobColumns+` FROM jobs WHERE id = $1`, id).Scan(jobRowDest(&r)...)
	return r, err
}

// loadJob reads job id unless it is soft-deleted, failing the test when it is
// missing.
func loadJob(t testing.TB, ex Executor, id string) jobRow {
	t.Helper()
	r, err := findJob(context.Background(), ex, id)
	require.NoError(t, err, "load job %s", id)
	return r
}

// loadJobIncludingDeleted reads job id, soft-deleted or not, failing the test
// when it is missing.
func loadJobIncludingDeleted(t testing.TB, ex Executor, id string) jobRow {
	t.Helper()
	r, err := findJobIncludingDeleted(context.Background(), ex, id)
	require.NoError(t, err, "load job %s", id)
	return r
}

// loadJobs reads the jobs that where selects, in the order it names: the text
// after FROM jobs WHERE, its placeholders binding args. It states its own
// soft-delete scope.
func loadJobs(t testing.TB, ex Executor, where string, args ...any) []jobRow {
	t.Helper()
	rows, err := ex.Query(context.Background(), `SELECT `+allJobColumns+` FROM jobs WHERE `+where, args...)
	require.NoError(t, err, where)
	defer func() { _ = rows.Close() }()
	var out []jobRow
	for rows.Next() {
		var r jobRow
		require.NoError(t, rows.Scan(jobRowDest(&r)...))
		out = append(out, r)
	}
	require.NoError(t, rows.Err())
	return out
}

// createJob inserts row on ex, every column written, after applying the
// defaults a job the runtime enqueues gets and a fixture leaves zero: the kind
// is required and the JSON columns are never empty (completeRow); the id is
// minted; the times are the context clock's now; and the queue, state,
// priority and attempt budget take the runtime's defaults. A held job is held for
// its due time since it was created, unless row says otherwise. A state that is not
// a job state is refused. It fills row in place and returns the database's
// error, so a test of a refused insert sees it.
func createJob(ctx context.Context, ex Executor, row *jobRow) error {
	if err := completeRow(row); err != nil {
		return err
	}
	now := clock.ClockFrom(ctx).Now(ctx)
	if row.ID == "" {
		row.ID = ids.NewID()
	}
	if row.CreatedAt.IsZero() {
		row.CreatedAt = now
	}
	if row.UpdatedAt.IsZero() {
		row.UpdatedAt = now
	}
	if row.Queue == "" {
		row.Queue = defaultQueue
	}
	if row.State == "" {
		row.State = string(StateAvailable)
	}
	if !JobState(row.State).Valid() {
		return newValidationError("state", "is not a recognized job state")
	}
	if row.Priority == 0 {
		row.Priority = defaultPriority
	}
	if row.MaxAttempts == 0 {
		row.MaxAttempts = defaultMaxAttempts
	}
	if row.ScheduledAt.IsZero() {
		row.ScheduledAt = now
	}
	if row.State == string(StateHeld) && row.HeldAt == nil {
		row.HoldReason, row.HoldUntil, row.HeldAt = new(string(HoldDue)), &row.ScheduledAt, &row.CreatedAt
	}
	_, err := withSQLiteTimes(ex).Exec(ctx, `INSERT INTO jobs (`+allJobColumns+`) VALUES (`+placeholderList(30)+`)`,
		jobRowArgs(row)...)
	return err
}

// insertJob is createJob on the real clock, failing the test on an error. It
// returns the row as written.
func insertJob(t testing.TB, ex Executor, row jobRow) jobRow {
	t.Helper()
	require.NoError(t, createJob(context.Background(), ex, &row), "insert job")
	return row
}

// hostMetadata returns row's metadata without what the runtime stores of the job it
// follows, which must be there: what a test of a hook or of a trace context compares.
func hostMetadata(t testing.TB, row jobRow) string {
	t.Helper()
	var keys map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(row.Metadata, &keys))
	require.Contains(t, keys, metadataKeyEnded)
	delete(keys, metadataKeyEnded)
	out, err := json.Marshal(keys)
	require.NoError(t, err)
	return string(out)
}

// softDeleteJob soft-deletes a job, as a host retiring it would.
func softDeleteJob(t testing.TB, ex Executor, id string) {
	t.Helper()
	softDeleteJobAt(t, ex, id, time.Now())
}

// softDeleteJobAt marks job id deleted at at, as a host retiring a job does:
// the row stays, with deleted_at set, and the runtime leaves it out.
func softDeleteJobAt(t testing.TB, ex Executor, id string, at time.Time) {
	t.Helper()
	mustExec(t, ex, `UPDATE jobs SET deleted_at = $1 WHERE id = $2 AND deleted_at IS NULL`, at, id)
}

// jobRunArgs lists r's fields in jobRunColumns' order.
func jobRunArgs(r *jobRunRow) []any {
	return []any{
		r.ID, r.JobID, r.Attempt, r.Kind, r.Queue, r.ExecutorClass, r.ExecutorID, r.StartedAt, r.FinishedAt,
		r.Outcome, r.ErrorClass, r.ErrorMessage, r.ErrorPayload, r.Output, r.DurationMs, r.QueueWaitMs,
		r.CostMicros, r.EnqueuedChildren, r.ErrorFingerprint, r.JobState, r.Superseded, r.Progress, r.ProgressAt,
		r.CreatedAt,
	}
}

// createRun inserts row on ex, every column written, after the defaults and
// checks the runtime's own insert applies (newRunRow). It fills row in place
// and returns the database's error.
func createRun(ctx context.Context, ex Executor, row *jobRunRow) error {
	r, err := newRunRow(ctx, *row)
	*row = r
	if err != nil {
		return err
	}
	_, err = withSQLiteTimes(ex).Exec(ctx, `INSERT INTO job_runs (`+jobRunColumns+`) VALUES (`+placeholderList(24)+`)`,
		jobRunArgs(row)...)
	return err
}

// insertRun is createRun on the real clock, failing the test on an error. It
// returns the row as written.
func insertRun(t testing.TB, ex Executor, row jobRunRow) jobRunRow {
	t.Helper()
	require.NoError(t, createRun(context.Background(), ex, &row), "insert run")
	return row
}

// findRun reads run id. A missing run is sql.ErrNoRows.
func findRun(ctx context.Context, ex Executor, id string) (jobRunRow, error) {
	var r jobRunRow
	err := ex.QueryRow(ctx, `SELECT `+jobRunColumns+` FROM job_runs WHERE id = $1`, id).Scan(jobRunDest(&r)...)
	return r, err
}

// loadRun reads run id, failing the test when it is missing.
func loadRun(t testing.TB, ex Executor, id string) jobRunRow {
	t.Helper()
	r, err := findRun(context.Background(), ex, id)
	require.NoError(t, err, "load run %s", id)
	return r
}

// loadRuns reads the runs that where selects, in the order it names: the text
// after FROM job_runs WHERE, its placeholders binding args.
func loadRuns(t testing.TB, ex Executor, where string, args ...any) []jobRunRow {
	t.Helper()
	runs, err := queryRunRows(context.Background(), ex, `SELECT `+jobRunColumns+` FROM job_runs WHERE `+where, args...)
	require.NoError(t, err, where)
	return runs
}

// periodicArgs lists p's fields in periodicColumns' order.
func periodicArgs(p *jobPeriodicRow) []any {
	return []any{
		p.ID, p.Slug, p.Kind, p.ArgsTemplate, p.Queue, p.CronExpr, p.IntervalSeconds, p.NextRunAt,
		p.LastEnqueuedAt, p.IsActive, p.Source, p.PausedAt, p.PausedByType, p.PausedByID, p.PausedReason,
		p.RecentJobs, p.CreatedAt, p.UpdatedAt, p.OverlapPolicy, p.CatchUpPolicy, p.MaxCatchUp,
	}
}

// createPeriodic inserts row on ex, every column written, after the checks and
// defaults the runtime's own insert applies (checkPeriodicRow, then
// newPeriodicRow) and the column defaults a fixture leaves zero: active, the
// periodic queue, an empty args template and an empty fire history. Unlike the
// runtime's insert it does not skip a slug that exists: the database's error
// is returned. It fills row in place.
func createPeriodic(ctx context.Context, ex Executor, row *jobPeriodicRow) error {
	p, err := checkPeriodicRow(ctx, *row)
	if err != nil {
		return err
	}
	p = newPeriodicRow(ctx, p)
	if p.IsActive == nil {
		active := true
		p.IsActive = &active
	}
	if len(p.RecentJobs) == 0 {
		p.RecentJobs = jsonText("[]")
	}
	*row = p
	_, err = withSQLiteTimes(ex).Exec(ctx,
		`INSERT INTO job_periodics (`+periodicColumns+`) VALUES (`+placeholderList(21)+`)`, periodicArgs(row)...)
	return err
}

// loadAudits reads the audit entries that where selects, in the order it
// names: the text after FROM job_audit WHERE, its placeholders binding args.
func loadAudits(t testing.TB, ex Executor, where string, args ...any) []jobAuditRow {
	t.Helper()
	out, err := queryAuditRows(context.Background(), ex, `SELECT `+auditColumns+` FROM job_audit WHERE `+where, args)
	require.NoError(t, err, where)
	return out
}

// insertAudit inserts entry on ex, every column written. A zero id is minted, a
// zero created_at is now, and empty details are the empty object its column
// defaults to.
func insertAudit(t testing.TB, ex Executor, entry jobAuditRow) jobAuditRow {
	t.Helper()
	if entry.ID == "" {
		entry.ID = ids.NewID()
	}
	if entry.CreatedAt.IsZero() {
		entry.CreatedAt = time.Now()
	}
	if len(entry.Details) == 0 {
		entry.Details = jsonText("{}")
	}
	mustExec(t, withSQLiteTimes(ex), `INSERT INTO job_audit (`+auditColumns+`) VALUES (`+placeholderList(11)+`)`,
		entry.ID, entry.CreatedAt, entry.TargetType, entry.TargetID, entry.Action, entry.ActorType, entry.ActorID,
		entry.Reason, entry.Source, entry.RequestID, entry.Details)
	return entry
}

// loadNode reads node id's job_nodes row, failing the test when it is missing.
func loadNode(t testing.TB, ex Executor, id string) jobNodeRow {
	t.Helper()
	var r jobNodeRow
	require.NoError(t, ex.QueryRow(context.Background(),
		`SELECT `+jobNodeColumns+` FROM job_nodes WHERE id = $1`, id).Scan(jobNodeDest(&r)...), "load node %s", id)
	return r
}

// insertNode inserts node on ex, every column written. Empty runners and kinds
// are the empty arrays their columns default to.
func insertNode(t testing.TB, ex Executor, node jobNodeRow) jobNodeRow {
	t.Helper()
	if len(node.Runners) == 0 {
		node.Runners = jsonText("[]")
	}
	if len(node.Kinds) == 0 {
		node.Kinds = jsonText("[]")
	}
	mustExec(t, withSQLiteTimes(ex), `INSERT INTO job_nodes (`+jobNodeColumns+`) VALUES (`+placeholderList(14)+`)`,
		node.ID, node.ExecutorID, node.Host, node.Version, node.CommitHash, node.StartedAt, node.HeartbeatAt,
		node.StoppedAt, node.Scheduler, node.Draining, node.DrainRequestedAt, node.Runners, node.Kinds, node.RuntimeVersion)
	return node
}

// placeholderList returns "$1, $2, …, $n".
func placeholderList(n int) string {
	marks := make([]string, n)
	for i := range marks {
		marks[i] = "$" + strconv.Itoa(i+1)
	}
	return strings.Join(marks, ", ")
}

// inlineSQL returns query, a statement as the runtime sends it, with each $n
// placeholder outside a string literal replaced by args[n-1] written as a SQL
// literal, so a test can re-run a captured statement as it ran (EXPLAIN it, or
// read what it read). A string is quoted, with its quotes doubled; a time is
// quoted in the layout SQLite stores it in, which PostgreSQL reads as a
// timestamptz; nil and a nil pointer are NULL; a bool is true or false.
func inlineSQL(query string, args []any) string {
	var b strings.Builder
	inString := false
	for i := 0; i < len(query); i++ {
		c := query[i]
		switch {
		case c == '\'':
			inString = !inString
			b.WriteByte(c)
		case c == '$' && !inString && i+1 < len(query) && query[i+1] >= '0' && query[i+1] <= '9':
			j := i + 1
			for j < len(query) && query[j] >= '0' && query[j] <= '9' {
				j++
			}
			n, _ := strconv.Atoi(query[i+1 : j])
			if n < 1 || n > len(args) {
				b.WriteString(query[i:j])
			} else {
				b.WriteString(sqlLiteral(args[n-1]))
			}
			i = j - 1
		default:
			b.WriteByte(c)
		}
	}
	return b.String()
}

// sqlLiteral writes v as a SQL literal (inlineSQL).
func sqlLiteral(v any) string {
	if valuer, ok := v.(driver.Valuer); ok {
		dv, err := valuer.Value()
		if err != nil {
			panic(fmt.Sprintf("sqlLiteral: %v", err))
		}
		v = dv
	}
	rv := reflect.ValueOf(v)
	if v == nil || (rv.Kind() == reflect.Pointer && rv.IsNil()) {
		return "NULL"
	}
	if rv.Kind() == reflect.Pointer {
		return sqlLiteral(rv.Elem().Interface())
	}
	switch x := v.(type) {
	case string:
		return "'" + strings.ReplaceAll(x, "'", "''") + "'"
	case []byte:
		return sqlLiteral(string(x))
	case time.Time:
		return sqlLiteral(sqliteTimeText(x))
	case bool:
		return strconv.FormatBool(x)
	}
	return fmt.Sprint(v)
}
