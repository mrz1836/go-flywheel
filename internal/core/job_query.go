package core

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"time"
)

// JobSort is the order QueryJobs lists jobs in. Every sort is broken by the job
// id, so a page boundary never falls between two rows it cannot tell apart.
type JobSort string

const (
	// JobSortNewest lists jobs by id, descending: UUIDv7 ids are insert order,
	// so this is newest first. It is the zero Sort.
	JobSortNewest JobSort = "newest"
	// JobSortOldest lists jobs by id, ascending: oldest first.
	JobSortOldest JobSort = "oldest"
	// JobSortFinished lists terminal jobs by finalized_at, then id, both
	// descending: the most recently finished first. Its States must be terminal
	// only.
	JobSortFinished JobSort = "finished"
	// JobSortScheduled lists waiting jobs by scheduled_at, then id, both
	// ascending: the next to become claimable first. Its States must be
	// non-terminal only. A job past its expiry is listed until a pass ends it, though
	// nothing claims it any more (JobView.ExpiresAt).
	JobSortScheduled JobSort = "scheduled"
)

// MaxContainmentWindow is the widest created window a containment filter
// (JobQuery.ArgsContains, JobQuery.MetadataContains) or a text search
// (JobQuery.ErrorContains) may search.
const MaxContainmentWindow = 7 * 24 * time.Hour

// JobQuery filters, orders, and pages a QueryJobs read. Fields combine with
// AND; the values within one field combine with OR. The zero value lists the
// newest 50 jobs of every kind, queue, and state.
type JobQuery struct {
	// IDs matches these exact job ids, at most MaxReadLimit of them.
	IDs []string
	// States matches a job in any of these states. One past its expiry is in the state
	// it waited in until a pass ends it, and then in StateExpired.
	States []JobState
	// Kinds matches a job of any of these kinds.
	Kinds []string
	// Queues matches a job on any of these queues.
	Queues []string
	// Tags matches a job carrying any of these tags.
	Tags []string
	// LimitNames matches a job under any of the limits with these names (InsertOpts.Limit),
	// whatever its key; at most MaxReadLimit names. This is no limit on how many jobs are listed,
	// which Limit is.
	LimitNames []string
	// LimitKeys matches a job under any of exactly these limits, name and key. An empty Key is
	// what it is on a job: it matches the jobs that give none, and never those of every key,
	// which LimitNames does. So a key that a program forgot to fill in selects no customer's
	// jobs, and not all of them. At most MaxReadLimit.
	LimitKeys []LimitKey
	// HoldReasons matches a held job by why the runtime holds it (JobView.Hold), such as
	// HoldLimit for those that wait for their limit to have room. A job in any state but
	// StateHeld has no reason, and never matches.
	HoldReasons []HoldReason
	// ParentJobID matches the children of this job.
	ParentJobID string
	// SourceJobID matches the jobs that follow this job: the continuations its ends
	// enqueued (InsertOpts.OnEnd, its kind's Defaults), and those that the ends of its
	// children did (Result.OnChildrenEnd), whatever became of them. A bulk cancel takes
	// one that waits by this field or by IDs, and by no other (BulkSkipContinuation).
	//
	// It is compared as ParentJobID is, by the database. Where the column is a uuid, an id
	// may be written in any form that PostgreSQL reads, and one that is no uuid is the
	// database's error. Where it is text, only the id as the runtime writes it matches.
	SourceJobID string
	// PriorityMin and PriorityMax bound the job's priority, inclusively; nil
	// leaves that end open.
	PriorityMin *int
	PriorityMax *int
	// AttemptMin and AttemptMax bound the job's attempt counter, inclusively;
	// nil leaves that end open.
	AttemptMin *int
	AttemptMax *int
	// CreatedFrom and CreatedTo bound when the job was inserted, [CreatedFrom,
	// CreatedTo), at millisecond precision. They are applied to the id, whose
	// UUIDv7 prefix is its insert time, so the primary key serves them, and a job
	// inserted under a simulated clock is found where its id puts it. A zero end
	// is open.
	CreatedFrom time.Time
	CreatedTo   time.Time
	// ScheduledFrom and ScheduledTo bound scheduled_at, [ScheduledFrom,
	// ScheduledTo). A zero end is open.
	ScheduledFrom time.Time
	ScheduledTo   time.Time
	// FinalizedFrom and FinalizedTo bound finalized_at, [FinalizedFrom,
	// FinalizedTo); a job with no finalized_at never matches a set bound. A zero
	// end is open.
	FinalizedFrom time.Time
	FinalizedTo   time.Time
	// ArgsContains matches a job whose args contain this JSON object
	// (PostgreSQL's @>). It needs CreatedFrom, and a created window of at most
	// MaxContainmentWindow, CreatedTo zero reading as the context clock's now; on
	// SQLite it returns ErrUnsupportedDialect.
	ArgsContains json.RawMessage
	// MetadataContains matches a job whose metadata contains this JSON object,
	// under ArgsContains' rules. A NULL metadata never matches.
	MetadataContains json.RawMessage
	// ErrorClasses matches a job whose latest attempt failed with any of these
	// error classes. A job's latest attempt is the run of the attempt its counter
	// names (jobs.attempt), so a job never claimed, or whose current attempt is
	// still running, matches none of the latest-run filters.
	ErrorClasses []ErrorClass
	// Fingerprint matches a job whose latest attempt stored this error
	// fingerprint (see ErrorFingerprint): 16 lowercase hex characters. A run
	// written before the runtime stored fingerprints never matches.
	Fingerprint string
	// ErrorContains matches a job whose latest attempt's error message contains
	// this text, in any case; %, _, and \ in it match only themselves. It needs
	// CreatedFrom, and a created window of at most MaxContainmentWindow, under
	// ArgsContains' rules; on SQLite it returns ErrUnsupportedDialect.
	ErrorContains string
	// Deleted lists the soft-deleted jobs instead of the live ones: the jobs
	// DeleteJob or a BulkJobs delete deleted, until RestoreJob brings one back or
	// retention or PurgeJob removes it. Every other filter applies as it does to
	// live jobs. BulkJobs refuses it.
	Deleted bool
	// Sort is the order of the page; empty is JobSortNewest.
	Sort JobSort
	// Cursor is the NextCursor of the previous page; empty reads the first page.
	// It is bound to the sort that issued it.
	Cursor string
	// Limit caps the page: zero or negative selects 50, and a larger value than
	// MaxReadLimit reads MaxReadLimit.
	Limit int
}

// JobListItem is one job of a QueryJobs page: its JobView, its metadata as
// stored, and a summary of its current attempt's run. It never carries the args.
type JobListItem struct {
	JobView
	// Metadata is the job's metadata object as stored; {} when it is empty or
	// NULL.
	Metadata json.RawMessage `json:"metadata"`
	// LatestRun summarizes the run of the attempt the job names (jobs.attempt);
	// nil before the first claim, or when that claim wrote no run.
	LatestRun *RunSummary `json:"latest_run,omitempty"`
	// DeletedAt is when the job was soft-deleted; nil on a live one, so it is set
	// only on a page JobQuery.Deleted asked for.
	DeletedAt *time.Time `json:"deleted_at,omitempty"`
}

// RunSummary is the short form of a job's run a list shows.
type RunSummary struct {
	RunID      string `json:"run_id"`
	Attempt    int    `json:"attempt"`
	Outcome    string `json:"outcome"`
	ErrorClass string `json:"error_class,omitempty"`
	// Error is the run's error message up to its first line break, cut at 256
	// bytes on a rune boundary; empty when the run recorded none.
	Error      string     `json:"error,omitempty"`
	StartedAt  time.Time  `json:"started_at"`
	FinishedAt *time.Time `json:"finished_at,omitempty"`
	DurationMs *int       `json:"duration_ms,omitempty"`
}

// JobPage is one page of a QueryJobs read.
type JobPage struct {
	// Items is the page, in the query's sort order; empty, never nil, when no job
	// matches.
	Items []JobListItem `json:"items"`
	// NextCursor reads the next page when passed as JobQuery.Cursor with the same
	// sort; empty on the last page.
	NextCursor string `json:"next_cursor,omitempty"`
}

// defaultQueryLimit is a QueryJobs page when JobQuery.Limit is not positive.
const defaultQueryLimit = 50

// maxRunErrorBytes is the most of a run's error a RunSummary carries.
const maxRunErrorBytes = 256

// QueryJobs lists the jobs q matches, one page at a time, reading through db as
// given, with no transaction of its own. It is the read behind a filtered job
// list: every field of q narrows the match, a field's values widen it, and
// soft-deleted jobs match only with Deleted set, which lists them alone. Each item
// carries the job's view, its metadata, and its current attempt's run in
// summary; no statement it runs loads args.
//
// # Sorts, and the index each wants
//
// JobSortNewest and JobSortOldest walk the primary key (UUIDv7 ids are insert
// order), and a created window is a range of it. A filter whose matches are
// common among the newest jobs reads a short stretch of that walk; one whose
// matches are rare there, or long past, walks far without its explorer index
// (ExplorerIndexSet: one kind, one queue, one state, or a tag on PostgreSQL)
// and reads its page straight off the index with one. JobSortFinished reads one
// range of jobs_finished per distinct state and merges them, as ListFinished
// does. JobSortScheduled sorts the jobs its states and filter select, which
// jobs_ready narrows to the claimable ones within a queue, so its cost grows
// with that backlog. A parent filter reads jobs_parent_state. Deleted reads
// idx_jobs_deleted_at, which holds the deleted jobs alone, and sorts them all for
// each page, so its cost grows with how many jobs are deleted and not with the
// live ones; on SQLite its finished sort walks jobs_finished instead. No query needs an
// explorer index to be correct, only to be fast: without one, the host's
// statement timeout bounds the read. Beside LimitNames or LimitKeys, the jobs that wait
// for the limit (HoldReasons of HoldLimit), and those in States that run or are ready
// to, are found by the limit's own indexes; its other jobs want jobs_explore_limit.
// docs/BENCHMARKS.md measures each shape at a million jobs.
//
// The latest-run filters (ErrorClasses, Fingerprint, ErrorContains) are one
// EXISTS over each candidate's latest run, a probe of job_runs_job_attempt per
// job the other filters let through, so they are cheapest beside a created
// window, a kind, or a state that narrows the candidates first.
//
// # Pages
//
// A page holds at most q.Limit items (50 when zero, never more than
// MaxReadLimit). NextCursor, set only when another page exists, continues the
// same sort: the id breaks every tie, so no row is skipped or repeated across
// pages. A cursor is bound to its sort and not to the filter.
//
// # Refusals
//
// Before any statement runs, it returns a *ValidationError naming its field for
// an unknown state (states) or sort (sort); a minimum above its maximum
// (priority, attempt); an empty or inverted window (created, scheduled,
// finalized); more than MaxReadLimit ids, names or limits (ids, limit_names, limit_keys);
// a limit's name that is empty or has an "=" in it (limit_names, limit_keys); an unknown
// reason of a hold (hold_reasons); JobSortFinished unless States is non-empty and terminal
// only, or JobSortScheduled unless it is non-empty and non-terminal only (states); a
// containment filter that is not a JSON object, or whose created window is open or wider
// than MaxContainmentWindow (args_contains, metadata_contains); an unknown error class (error_classes); a
// fingerprint that is not 16 lowercase hex characters (fingerprint); an
// ErrorContains whose created window is open or wider than MaxContainmentWindow
// (error_contains); and a cursor that is malformed or from another sort
// (cursor).
//
// # SQLite
//
// The containment filters and ErrorContains return ErrUnsupportedDialect. A tag
// filter reads json_each with no index. Scheduled and finalized windows, the
// time sorts, and their cursors compare as text, as ListFinished's do, and in
// time order: every time is stored in UTC (NormalizeRunTimestamps converts the
// ones an earlier release stored in another zone).
func QueryJobs(ctx context.Context, db Executor, q JobQuery) (JobPage, error) {
	if err := validateJobFilter(ctx, q, string(dialectOf(db))); err != nil {
		return JobPage{}, err
	}
	sortBy, cursor, err := validateJobSort(q)
	if err != nil {
		return JobPage{}, err
	}
	limit := readLimit(q.Limit, defaultQueryLimit)
	ex := withSQLiteTimes(db)

	var rows []jobListRow
	if sortBy == JobSortFinished {
		rows, err = finishedQueryRows(ctx, ex, q, cursor, limit)
	} else {
		rows, err = queryRows(ctx, ex, q, sortBy, cursor, limit)
	}
	if err != nil {
		return JobPage{}, fmt.Errorf("flywheel: query jobs: %w", err)
	}

	page := JobPage{Items: make([]JobListItem, 0, min(len(rows), limit))}
	if len(rows) > limit {
		next, err := encodeQueryCursor(cursorAfter(sortBy, rows[limit-1].Job))
		if err != nil {
			return JobPage{}, fmt.Errorf("flywheel: query jobs: %w", err)
		}
		page.NextCursor = next
		rows = rows[:limit]
	}
	for i := range rows {
		page.Items = append(page.Items, jobListItemFromRow(rows[i]))
	}
	return page, nil
}

// jobListRow is one row of a page of jobs, read as jobListColumns: the job's
// view columns and its metadata, and its current attempt's run, every run
// column NULL when the job has none.
type jobListRow struct {
	Job           jobRow
	RunID         *string
	RunAttempt    *int
	RunOutcome    *string
	RunErrorClass *string
	RunError      *string
	RunStartedAt  *time.Time
	RunFinishedAt *time.Time
	RunDurationMs *int
}

// jobListColumns is a page's select list, in the order jobListDest scans it:
// the JobView's columns, the metadata and deleted_at, each qualified with jobs. so the
// joined run's columns of the same name never capture it, and the run's
// summary. The error is cut in SQL to maxRunErrorBytes characters, so a page
// never carries a run's whole message.
func jobListColumns() string {
	var b strings.Builder
	for _, c := range jobViewColumns() {
		b.WriteString("jobs.")
		b.WriteString(c)
		b.WriteString(", ")
	}
	fmt.Fprintf(&b, "jobs.metadata, jobs.deleted_at, r.id AS run_id, r.attempt AS run_attempt, r.outcome AS run_outcome, "+
		"r.error_class AS run_error_class, substr(r.error_message, 1, %d) AS run_error, "+
		"r.started_at AS run_started_at, r.finished_at AS run_finished_at, r.duration_ms AS run_duration_ms",
		maxRunErrorBytes)
	return b.String()
}

// jobListDest returns where a row selected as jobListColumns scans to: r's
// fields, in the select list's order.
func jobListDest(r *jobListRow) []any {
	return append(jobViewDest(&r.Job), (*[]byte)(&r.Job.Metadata), &r.Job.DeletedAt,
		&r.RunID, &r.RunAttempt, &r.RunOutcome, &r.RunErrorClass, &r.RunError,
		&r.RunStartedAt, &r.RunFinishedAt, &r.RunDurationMs)
}

// listPageSQL is a page's statement: the jobs where narrows, soft-deleted ones
// left out, each joined to the run of the attempt it names (the join
// ListRunning makes), in order, at most limit of them. The limit binds on a,
// after the values of where's conditions.
func listPageSQL(a *sqlArgs, d Dialect, where []string, order string, limit int) string {
	var b strings.Builder
	b.WriteString("SELECT ")
	b.WriteString(jobListColumns())
	b.WriteString(" FROM jobs LEFT JOIN job_runs r ON r.job_id = jobs.id AND r.attempt = jobs.attempt WHERE ")
	for _, cond := range where {
		b.WriteString(cond)
		b.WriteString(" AND ")
	}
	b.WriteString("jobs.deleted_at IS NULL ORDER BY ")
	b.WriteString(order)
	b.WriteString(" ")
	b.WriteString(limitSQL(a, d, limit))
	return b.String()
}

// deletedPageSQL is listPageSQL for the soft-deleted jobs alone. The page is cut
// from jobs first and joined to its runs after, so sorting many deleted jobs
// reads no run but the page's.
//
// The sort is spelled so that no index in page order can serve it. A planner
// takes the deleted jobs to be spread evenly over the ids, so it expects a walk
// of the primary key to meet a page of them soon; when the deleted ones are the
// oldest, that walk reads every live job first. On PostgreSQL the leading key is
// false for every row the statement reads, and no index is ordered by it; on
// SQLite the + takes the id's index away. What is left is idx_jobs_deleted_at,
// which holds the deleted jobs alone, or an index the filter narrows more by.
func deletedPageSQL(a *sqlArgs, d Dialect, where []string, order string, limit int) string {
	var inner strings.Builder
	for _, c := range jobViewColumns() {
		inner.WriteString("jobs." + c + ", ")
	}
	unindexed := "jobs.deleted_at IS NULL, " + order
	if d != DialectPostgres {
		unindexed = strings.Replace(order, "jobs.id", "+jobs.id", 1)
	}
	return "SELECT " + jobListColumns() + " FROM (SELECT " + inner.String() + "jobs.metadata, jobs.deleted_at FROM jobs WHERE " +
		strings.Join(append(where, "jobs.deleted_at IS NOT NULL"), " AND ") + " ORDER BY " + unindexed + " " +
		limitSQL(a, d, limit) + ") AS jobs LEFT JOIN job_runs r ON r.job_id = jobs.id AND r.attempt = jobs.attempt ORDER BY " + order
}

// pageSQL is the statement that reads one of q's pages: deletedPageSQL's for the
// deleted jobs, else listPageSQL's.
func pageSQL(a *sqlArgs, d Dialect, q JobQuery, where []string, order string, limit int) string {
	if q.Deleted {
		return deletedPageSQL(a, d, where, order, limit)
	}
	return listPageSQL(a, d, where, order, limit)
}

// queryListRows runs query, a statement selecting jobListColumns, on ex and
// returns every row it reads.
func queryListRows(ctx context.Context, ex Executor, query string, args []any) ([]jobListRow, error) {
	return queryAll(ctx, ex, jobListDest, query, args...)
}

// queryRows reads one page of the newest, oldest, or scheduled sort, and one row
// more, which tells QueryJobs whether another page follows.
func queryRows(ctx context.Context, ex Executor, q JobQuery, sortBy JobSort, c *queryCursor, limit int) ([]jobListRow, error) {
	var a sqlArgs
	where := jobFilterConds(&a, q, dialectOf(ex))
	id := "jobs.id"
	if q.Deleted && dialectOf(ex) != DialectPostgres {
		// SQLite, which guesses without table statistics, would take the primary
		// key's range for the cursor (see deletedPageSQL).
		id = "+jobs.id"
	}
	var order string
	switch sortBy {
	case JobSortOldest:
		if c != nil {
			where = append(where, id+" > "+a.bind(c.ID))
		}
		order = "jobs.id ASC"
	case JobSortScheduled:
		if c != nil {
			where = append(where, "(jobs.scheduled_at > "+a.bind(*c.Time)+
				" OR (jobs.scheduled_at = "+a.bind(*c.Time)+" AND jobs.id > "+a.bind(c.ID)+"))")
		}
		order = "jobs.scheduled_at ASC, jobs.id ASC"
	default:
		if c != nil {
			where = append(where, id+" < "+a.bind(c.ID))
		}
		order = "jobs.id DESC"
	}
	query := pageSQL(&a, dialectOf(ex), q, where, order, limit+1)
	return queryListRows(ctx, ex, query, a.vals)
}

// finishedQueryRows reads the finished sort: one range of jobs_finished per
// distinct state, each in page order and one row past the page, merged by
// finalized_at, then id, both descending. A state named twice is read once, or
// the merge would list its jobs twice. A single state IN (…) ORDER BY
// finalized_at would sort every terminal job instead.
func finishedQueryRows(ctx context.Context, ex Executor, q JobQuery, c *queryCursor, limit int) ([]jobListRow, error) {
	var all []jobListRow
	for _, s := range distinctStates(q.States) {
		one := q
		one.States = []JobState{s}
		var a sqlArgs
		where := append(jobFilterConds(&a, one, dialectOf(ex)), "jobs.finalized_at IS NOT NULL")
		if c != nil {
			where = append(where, "(jobs.finalized_at < "+a.bind(*c.Time)+
				" OR (jobs.finalized_at = "+a.bind(*c.Time)+" AND jobs.id < "+a.bind(c.ID)+"))")
		}
		query := pageSQL(&a, dialectOf(ex), q, where, "jobs.finalized_at DESC, jobs.id DESC", limit+1)
		rows, err := queryListRows(ctx, ex, query, a.vals)
		if err != nil {
			return nil, fmt.Errorf("read %s page: %w", s, err)
		}
		all = append(all, rows...)
	}
	sort.Slice(all, func(i, j int) bool {
		a, b := all[i].Job.FinalizedAt, all[j].Job.FinalizedAt
		if !a.Equal(*b) {
			return a.After(*b)
		}
		return all[i].Job.ID > all[j].Job.ID
	})
	return all, nil
}

// cursorAfter is the cursor that continues sortBy past job.
func cursorAfter(sortBy JobSort, job jobRow) queryCursor {
	c := queryCursor{Sort: sortBy, ID: job.ID}
	switch sortBy {
	case JobSortFinished:
		c.Time = job.FinalizedAt
	case JobSortScheduled:
		at := job.ScheduledAt
		c.Time = &at
	}
	return c
}

// jobListItemFromRow builds a page item: the job's view, its metadata as stored
// ({} when empty or NULL), and its run's summary when it has one.
func jobListItemFromRow(r jobListRow) JobListItem {
	item := JobListItem{JobView: jobViewFromRow(r.Job), Metadata: json.RawMessage(`{}`), DeletedAt: r.Job.DeletedAt}
	if len(r.Job.Metadata) > 0 {
		item.Metadata = json.RawMessage(r.Job.Metadata)
	}
	if r.RunID == nil {
		return item
	}
	run := &RunSummary{
		RunID:      *r.RunID,
		Attempt:    deref(r.RunAttempt),
		Outcome:    deref(r.RunOutcome),
		ErrorClass: deref(r.RunErrorClass),
		Error:      runErrorLine(deref(r.RunError)),
		FinishedAt: r.RunFinishedAt,
		DurationMs: r.RunDurationMs,
	}
	run.StartedAt = deref(r.RunStartedAt)
	item.LatestRun = run
	return item
}

// runErrorLine is a run's error as a list shows it: up to its first line break,
// cut at maxRunErrorBytes on a rune boundary.
func runErrorLine(s string) string {
	if i := strings.IndexAny(s, "\r\n"); i >= 0 {
		s = s[:i]
	}
	return truncate(s, maxRunErrorBytes)
}

// validateJobFilter refuses a filter QueryJobs and CountJobs cannot run, before
// any statement does. Each refusal is a *ValidationError naming its field. A
// containment filter is validated before the dialect is checked, so a host
// learns the same field errors on both; only then does SQLite, which cannot
// express one, refuse it with ErrUnsupportedDialect.
func validateJobFilter(ctx context.Context, q JobQuery, dialect string) error {
	for _, s := range q.States {
		if !s.Valid() {
			return newValidationError("states", fmt.Sprintf("%q is not a job state", s))
		}
	}
	if q.PriorityMin != nil && q.PriorityMax != nil && *q.PriorityMin > *q.PriorityMax {
		return newValidationError("priority", "minimum is above the maximum")
	}
	if q.AttemptMin != nil && q.AttemptMax != nil && *q.AttemptMin > *q.AttemptMax {
		return newValidationError("attempt", "minimum is above the maximum")
	}
	windows := []struct {
		field    string
		from, to time.Time
	}{
		{"created", q.CreatedFrom, q.CreatedTo},
		{"scheduled", q.ScheduledFrom, q.ScheduledTo},
		{"finalized", q.FinalizedFrom, q.FinalizedTo},
	}
	for _, w := range windows {
		if !w.from.IsZero() && !w.to.IsZero() && !w.to.After(w.from) {
			return newValidationError(w.field, "window is empty or inverted: its end must be after its start")
		}
	}
	if len(q.IDs) > MaxReadLimit {
		return newValidationError("ids", fmt.Sprintf("has more than %d entries", MaxReadLimit))
	}
	if err := checkLimitFilter(q); err != nil {
		return err
	}
	for _, r := range q.HoldReasons {
		if !r.Valid() {
			return newValidationError("hold_reasons", fmt.Sprintf("%q is not a reason that a job is held for: due or limit", r))
		}
	}
	for _, c := range q.ErrorClasses {
		if !c.Valid() {
			return newValidationError("error_classes", fmt.Sprintf("%q is not an error class", c))
		}
	}
	if q.Fingerprint != "" && !validFingerprint(q.Fingerprint) {
		return newValidationError("fingerprint",
			fmt.Sprintf("%q is not %d lowercase hex characters", q.Fingerprint, fingerprintLen))
	}
	if err := validateContainment(ctx, "args_contains", q.ArgsContains, q); err != nil {
		return err
	}
	if err := validateContainment(ctx, "metadata_contains", q.MetadataContains, q); err != nil {
		return err
	}
	if q.ErrorContains != "" {
		if err := validateSearchWindow(ctx, "error_contains", q); err != nil {
			return err
		}
	}
	if dialect != "postgres" && (len(q.ArgsContains) > 0 || len(q.MetadataContains) > 0) {
		return fmt.Errorf("flywheel: containment filters need PostgreSQL: %w", ErrUnsupportedDialect)
	}
	if dialect != "postgres" && q.ErrorContains != "" {
		return fmt.Errorf("flywheel: error_contains needs PostgreSQL: %w", ErrUnsupportedDialect)
	}
	return nil
}

// checkLimitFilter refuses more limits than one statement should name, which SQLite would fail on, and
// a name that no job has: an empty one, and one that has a key in it.
func checkLimitFilter(q JobQuery) error {
	switch {
	case len(q.LimitNames) > MaxReadLimit:
		return newValidationError("limit_names", fmt.Sprintf("has more than %d entries", MaxReadLimit))
	case len(q.LimitKeys) > MaxReadLimit:
		return newValidationError("limit_keys", fmt.Sprintf("has more than %d entries", MaxReadLimit))
	}
	for _, name := range q.LimitNames {
		switch {
		case name == "":
			return newValidationError("limit_names", "has an empty name")
		case strings.Contains(name, "="):
			return newValidationError("limit_names", fmt.Sprintf(`has %q, and a name has no "=" in it: limit_keys finds the jobs of one key`, name))
		}
	}
	for _, k := range q.LimitKeys {
		switch {
		case !k.limited():
			return newValidationError("limit_keys", "has an entry without a name")
		case strings.Contains(k.Name, "="):
			return newValidationError("limit_keys", fmt.Sprintf(`has %q for a name, which has no "=" in it: give the key apart`, k.Name))
		}
	}
	return nil
}

// validateContainment refuses a containment filter that is not a JSON object, or
// that would search more than MaxContainmentWindow of created jobs (see
// validateSearchWindow). An empty value is no filter.
func validateContainment(ctx context.Context, field string, value json.RawMessage, q JobQuery) error {
	if len(value) == 0 {
		return nil
	}
	trimmed := bytes.TrimSpace(value)
	if len(trimmed) == 0 || trimmed[0] != '{' || !json.Valid(trimmed) {
		return newValidationError(field, "must be a JSON object")
	}
	return validateSearchWindow(ctx, field, q)
}

// validateSearchWindow refuses a filter, named field, that would search more
// than MaxContainmentWindow of created jobs: it needs CreatedFrom, and reads a
// zero CreatedTo as the context clock's now. The containment filters and
// ErrorContains share it. It binds nothing, so it reads the process's clock: a
// window's width is what it checks, and the query's bounds are the caller's.
func validateSearchWindow(ctx context.Context, field string, q JobQuery) error {
	if q.CreatedFrom.IsZero() {
		return newValidationError(field, "needs CreatedFrom: it searches a bounded created window")
	}
	to := q.CreatedTo
	if to.IsZero() {
		to = processNow(ctx)
	}
	if to.Sub(q.CreatedFrom) > MaxContainmentWindow {
		return newValidationError(field, "searches a created window wider than 7 days")
	}
	return nil
}

// validateJobSort resolves q's sort, empty reading as JobSortNewest, and decodes
// its cursor. It refuses an unknown sort, a time sort over states it cannot
// order, and a cursor that is malformed or that another sort issued. An empty
// States is refused for the finished and scheduled sorts: it means every state,
// and each of those sorts orders only one side of the terminal line.
func validateJobSort(q JobQuery) (JobSort, *queryCursor, error) {
	sortBy := q.Sort
	if sortBy == "" {
		sortBy = JobSortNewest
	}
	switch sortBy {
	case JobSortNewest, JobSortOldest:
	case JobSortFinished:
		if len(q.States) == 0 {
			return "", nil, newValidationError("states", "the finished sort needs terminal states to order")
		}
		for _, s := range q.States {
			if !isTerminalStateString(string(s)) {
				return "", nil, newValidationError("states",
					fmt.Sprintf("the finished sort orders terminal states only, and %q is not one", s))
			}
		}
	case JobSortScheduled:
		if len(q.States) == 0 {
			return "", nil, newValidationError("states", "the scheduled sort needs non-terminal states to order")
		}
		for _, s := range q.States {
			if isTerminalStateString(string(s)) {
				return "", nil, newValidationError("states",
					fmt.Sprintf("the scheduled sort orders non-terminal states only, and %q is terminal", s))
			}
		}
	default:
		return "", nil, newValidationError("sort",
			fmt.Sprintf("%q is not a sort: newest, oldest, finished, or scheduled", q.Sort))
	}
	if q.Cursor == "" {
		return sortBy, nil, nil
	}
	c, err := decodeQueryCursor(q.Cursor, sortBy)
	if err != nil {
		return "", nil, err
	}
	return sortBy, &c, nil
}

// queryCursorPrefix versions QueryJobs' cursor, so a later shape can tell its
// own cursors from this one's.
const queryCursorPrefix = "jq1."

// queryCursor is the key of the last row on a page: the sort that read it, the
// time that sort orders by (absent for the id sorts) as it was read, zone and
// all, and the id that breaks ties. It carries no filter: a cursor used with a
// changed filter reads that filter's rows past the key.
type queryCursor struct {
	Sort JobSort    `json:"s"`
	Time *time.Time `json:"t,omitempty"`
	ID   string     `json:"id"`
}

// encodeJSONCursor renders key as an opaque cursor: prefix, which names the read
// the cursor belongs to, then the key as base64url JSON without padding.
func encodeJSONCursor(prefix string, key any) (string, error) {
	body, err := json.Marshal(key)
	if err != nil {
		return "", fmt.Errorf("encode cursor: %w", err)
	}
	return prefix + base64.RawURLEncoding.EncodeToString(body), nil
}

// decodeJSONCursor reads into key a cursor encodeJSONCursor rendered with prefix,
// and reports false for a body that does not decode or for any other prefix.
func decodeJSONCursor(prefix, raw string, key any) bool {
	body, ok := strings.CutPrefix(raw, prefix)
	if !ok {
		return false
	}
	data, err := base64.RawURLEncoding.DecodeString(body)
	return err == nil && json.Unmarshal(data, key) == nil
}

// encodeQueryCursor renders c as an opaque cursor.
func encodeQueryCursor(c queryCursor) (string, error) {
	return encodeJSONCursor(queryCursorPrefix, c)
}

// decodeQueryCursor reads a cursor QueryJobs issued for sortBy, refusing another
// prefix, a body that does not decode, an empty id, a time sort's cursor without
// its time, and a cursor another sort issued.
func decodeQueryCursor(raw string, sortBy JobSort) (queryCursor, error) {
	malformed := newValidationError("cursor", "is malformed: pass the NextCursor of a previous page")
	var c queryCursor
	if !decodeJSONCursor(queryCursorPrefix, raw, &c) || c.ID == "" {
		return queryCursor{}, malformed
	}
	if c.Sort != sortBy {
		return queryCursor{}, newValidationError("cursor",
			fmt.Sprintf("was issued for another sort than %s", sortBy))
	}
	if (sortBy == JobSortFinished || sortBy == JobSortScheduled) && c.Time == nil {
		return queryCursor{}, malformed
	}
	return c, nil
}
