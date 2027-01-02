package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"strconv"
	"strings"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/spf13/cobra"
)

// newJobsCmd builds the `flywheel jobs` command group: ls, count, running,
// inspect, tree, history, logs, retry, cancel, reschedule, priority, pause,
// resume, delete, restore.
func newJobsCmd(configPath *string) *cobra.Command {
	cmd := &cobra.Command{Use: "jobs", Short: "Inspect and operate jobs"}
	cmd.AddCommand(
		newJobsLsCmd(configPath),
		newJobsCountCmd(configPath),
		newJobsRunningCmd(configPath),
		newJobsInspectCmd(configPath),
		newJobsTreeCmd(configPath),
		newJobsHistoryCmd(configPath),
		newJobsLogsCmd(configPath),
		newJobsRetryCmd(configPath),
		newJobsCancelCmd(configPath),
		newJobsRescheduleCmd(configPath),
		newJobsPriorityCmd(configPath),
		newJobsPauseCmd(configPath),
		newJobsResumeCmd(configPath),
		newJobsDeleteCmd(configPath),
		newJobsRestoreCmd(configPath),
	)
	return cmd
}

// jobFilterFlags are the filter flags `jobs ls` and `jobs count` share. A
// repeated flag matches any of its values; different flags must all match.
type jobFilterFlags struct {
	states, kinds, queues, tags []string
	limitNames, limitKeys       []string
	holds                       []string
	parent, source              string
	createdAfter, createdBefore string
	errorClasses                []string
	fingerprint, errorContains  string
	deleted                     bool
}

// register adds the filter flags to cmd.
func (f *jobFilterFlags) register(cmd *cobra.Command) {
	cmd.Flags().StringArrayVar(&f.states, "state", nil,
		"filter by state (available, running, succeeded, ...); repeat for any of several")
	cmd.Flags().StringArrayVar(&f.kinds, "kind", nil, "filter by job kind; repeat for any of several")
	cmd.Flags().StringArrayVar(&f.queues, "queue", nil, "filter by queue; repeat for any of several")
	cmd.Flags().StringArrayVar(&f.tags, "tag", nil, "filter by tag: a job carrying any of the repeated tags")
	cmd.Flags().StringArrayVar(&f.limitNames, "limit-name", nil,
		"filter by the name of the limit, whatever the key; repeat for any of several")
	cmd.Flags().StringArrayVar(&f.limitKeys, "limit-key", nil,
		"filter by limit and key: name=key, or a name alone for the jobs without a key; repeat for any of several")
	cmd.Flags().StringArrayVar(&f.holds, "hold", nil,
		"only held jobs, by why: limit waits for its limit to have room, due for its time; repeat for either")
	cmd.Flags().StringVar(&f.parent, "parent", "", "only the children of this job, by its id")
	cmd.Flags().StringVar(&f.source, "source", "", "only the jobs that follow this job, by its id: its continuations, and its batch's")
	cmd.Flags().StringVar(&f.createdAfter, "created-after", "", "only jobs created at or after this RFC 3339 time")
	cmd.Flags().StringVar(&f.createdBefore, "created-before", "", "only jobs created before this RFC 3339 time")
	cmd.Flags().StringArrayVar(&f.errorClasses, "error-class", nil,
		"filter by the latest attempt's error class (transient, permanent, validation, timeout); repeat for any of several")
	cmd.Flags().StringVar(&f.fingerprint, "fingerprint", "",
		"filter by the latest attempt's error fingerprint: 16 hex characters, as flywheel errors prints it")
	cmd.Flags().StringVar(&f.errorContains, "error-contains", "",
		"filter by text in the latest attempt's error message, in any case (PostgreSQL; needs --created-after, within 7 days)")
	cmd.Flags().BoolVar(&f.deleted, "deleted", false, "only deleted jobs, which are otherwise left out (restore one with jobs restore)")
}

// query builds the JobQuery the flags describe. The library validates it; a
// refusal prints as it comes.
func (f *jobFilterFlags) query() (flywheel.JobQuery, error) {
	q := flywheel.JobQuery{
		Kinds: f.kinds, Queues: f.queues, Tags: f.tags, Fingerprint: f.fingerprint, ErrorContains: f.errorContains,
		Deleted: f.deleted, ParentJobID: f.parent, SourceJobID: f.source,
	}
	for _, s := range f.states {
		q.States = append(q.States, flywheel.JobState(s))
	}
	for _, c := range f.errorClasses {
		q.ErrorClasses = append(q.ErrorClasses, flywheel.ErrorClass(c))
	}
	for _, r := range f.holds {
		q.HoldReasons = append(q.HoldReasons, flywheel.HoldReason(r))
	}
	err := limitFilter(&q, f.limitNames, f.limitKeys)
	if err != nil {
		return flywheel.JobQuery{}, err
	}
	if q.CreatedFrom, err = parseCreatedFlag("--created-after", f.createdAfter); err != nil {
		return flywheel.JobQuery{}, err
	}
	if q.CreatedTo, err = parseCreatedFlag("--created-before", f.createdBefore); err != nil {
		return flywheel.JobQuery{}, err
	}
	return q, nil
}

// parseCreatedFlag parses a created-window flag's RFC 3339 value; empty is an
// open end.
func parseCreatedFlag(name, value string) (time.Time, error) {
	if value == "" {
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339, value)
	if err != nil {
		return time.Time{}, fmt.Errorf("%s wants an RFC 3339 time such as 2026-06-22T00:00:00Z: %w", name, err)
	}
	return t, nil
}

// newJobsLsCmd lists jobs through QueryJobs: filtered by the shared flags,
// ordered by --sort, and paged with the cursor each page prints under its table.
func newJobsLsCmd(configPath *string) *cobra.Command {
	var (
		filter jobFilterFlags
		sortBy string
		cursor string
		limit  int
		asJSON bool
	)
	cmd := &cobra.Command{
		Use:   "ls",
		Short: "List jobs, filtered and paged",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			q, err := filter.query()
			if err != nil {
				return err
			}
			q.Sort, q.Cursor, q.Limit = flywheel.JobSort(sortBy), cursor, limit

			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			page, err := flywheel.QueryJobs(cmd.Context(), db.ex, q)
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), page)
			}
			header := []string{"ID", "KIND", "QUEUE", "STATE", "ATTEMPT", "ENQUEUED"}
			if q.Deleted {
				header = append(header, "DELETED")
			}
			t := newTable(cmd.OutOrStdout(), header...)
			for _, v := range page.Items {
				row := []any{
					v.ID, v.Kind, v.Queue, stateCell(flywheel.JobState(v.State)), v.Attempt,
					localTime(v.EnqueuedAt),
				}
				if v.DeletedAt != nil {
					row = append(row, localTime(*v.DeletedAt))
				}
				t.row(row...)
			}
			if err := t.flush(); err != nil {
				return err
			}
			if page.NextCursor != "" {
				_, _ = fmt.Fprintf(cmd.OutOrStdout(), "next: --cursor %s\n", page.NextCursor)
			}
			return nil
		},
	}
	filter.register(cmd)
	cmd.Flags().StringVar(&sortBy, "sort", string(flywheel.JobSortNewest),
		"order: newest, oldest, finished (terminal --state only), or scheduled (waiting --state only)")
	cmd.Flags().StringVar(&cursor, "cursor", "", "read the next page: the cursor printed under the previous one, with the same --sort")
	cmd.Flags().IntVar(&limit, "limit", 50, "maximum rows (at most 200)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit the page as JSON (items, next_cursor) instead of a table")
	return cmd
}

// newJobsCountCmd counts the jobs the shared filter flags match through
// CountJobsWithOptions: exactly up to --cap, then the cap and, on PostgreSQL,
// the planner's estimate.
func newJobsCountCmd(configPath *string) *cobra.Command {
	var (
		filter   jobFilterFlags
		countCap int64
		asJSON   bool
	)
	cmd := &cobra.Command{
		Use:   "count",
		Short: "Count the jobs a filter matches, exactly up to a cap",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			q, err := filter.query()
			if err != nil {
				return err
			}
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			n, err := flywheel.CountJobsWithOptions(cmd.Context(), db.ex, q, flywheel.CountOpts{Cap: countCap})
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), n)
			}
			_, err = fmt.Fprintln(cmd.OutOrStdout(), formatJobCount(n))
			return err
		},
	}
	filter.register(cmd)
	cmd.Flags().Int64Var(&countCap, "cap", 0, "count exactly up to this many jobs (0 selects 10,000; at most 100,000)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit the count as JSON (n, capped, estimate)")
	return cmd
}

// newJobsRunningCmd lists the jobs running right now, longest-running first,
// each compared against its kind's baseline from the stats rollups.
func newJobsRunningCmd(configPath *string) *cobra.Command {
	var (
		kind   string
		queue  string
		limit  int
		asJSON bool
	)
	cmd := &cobra.Command{
		Use:   "running",
		Short: "List running jobs, longest-running first, flagging any far slower than their kind's baseline",
		Args:  cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()
			return runJobsRunning(cmd.Context(), cmd.OutOrStdout(), db.ex, flywheel.ListRunningParams{
				Kind: kind, Queue: queue, Limit: limit, WithBaseline: true,
			}, asJSON)
		},
	}
	cmd.Flags().StringVar(&kind, "kind", "", "filter by job kind")
	cmd.Flags().StringVar(&queue, "queue", "", "filter by queue")
	cmd.Flags().IntVar(&limit, "limit", 100, "maximum rows")
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit JSON instead of a table")
	return cmd
}

// runJobsRunning reads the running jobs through db and writes them to w, as JSON
// or a table. It is the testable core of `jobs running`.
func runJobsRunning(ctx context.Context, w io.Writer, db flywheel.Executor, p flywheel.ListRunningParams, asJSON bool) error {
	running, err := flywheel.ListRunning(ctx, db, p)
	if err != nil {
		return err
	}
	if asJSON {
		return writeJSON(w, running)
	}
	t := newTable(w, "JOB ID", "KIND", "QUEUE", "ATTEMPT", "ELAPSED", "LEASE", "BASELINE P99", "SLOW")
	for i := range running {
		r := running[i]
		elapsed := "starting"
		if !r.Starting {
			elapsed = formatStatDuration(r.Elapsed)
		}
		lease := "ok"
		switch {
		case r.LeasedUntil == nil:
			lease = "-"
		case r.LeaseExpired:
			lease = "expired"
		}
		baseline := "-"
		if r.BaselineP99 != nil {
			baseline = formatStatDuration(*r.BaselineP99)
		}
		slow := ""
		if r.Slow {
			slow = "SLOW"
		}
		t.row(r.JobID, r.Kind, r.Queue, fmt.Sprintf("%d/%d", r.Attempt, r.MaxAttempts), elapsed, lease, baseline, slow)
	}
	return t.flush()
}

// newJobsInspectCmd shows a job in full and its run history, its args bounded
// by --max-args-bytes.
func newJobsInspectCmd(configPath *string) *cobra.Command {
	var (
		maxArgsBytes int
		asJSON       bool
	)
	cmd := &cobra.Command{
		Use:   "inspect <job-id>",
		Short: "Show a job in full and its run history",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			ctx := cmd.Context()
			job, err := flywheel.GetJobWithOptions(ctx, db.ex, args[0], flywheel.GetJobOpts{MaxArgsBytes: maxArgsBytes})
			if err != nil {
				return err
			}
			runs, err := flywheel.ListRuns(ctx, db.ex, args[0], flywheel.ListRunsParams{Limit: 50})
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), map[string]any{"job": job, "runs": runs})
			}
			now, err := databaseNow(ctx, db.ex)
			if err != nil {
				return err
			}
			return writeJobDetail(cmd.OutOrStdout(), job, runs, now)
		},
	}
	cmd.Flags().IntVar(&maxArgsBytes, "max-args-bytes", 64<<10,
		"print args up to this many bytes, and only their size past it (0 selects 1 MiB; negative prints any size)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit JSON instead of text")
	return cmd
}

// newJobsTreeCmd prints what came of a job through JobTree, one line per node indented
// by its depth, within the walk's depth and node bounds.
func newJobsTreeCmd(configPath *string) *cobra.Command {
	var (
		depth, nodes int
		asJSON       bool
	)
	cmd := &cobra.Command{
		Use:   "tree <job-id>",
		Short: "Show a job, what follows it, and its children, down the tree",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			res, err := flywheel.JobTree(cmd.Context(), db.ex, args[0], flywheel.JobTreeParams{MaxDepth: depth, MaxNodes: nodes})
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), res)
			}
			writeTreeNode(cmd.OutOrStdout(), screenFor(cmd.OutOrStdout()), res.Root, "")
			if res.Truncated {
				_, _ = fmt.Fprintln(cmd.OutOrStdout(),
					"truncated: a bound left jobs unlisted; raise --depth or --nodes to see more")
			}
			return nil
		},
	}
	cmd.Flags().IntVar(&depth, "depth", 0, "levels below the job to list (0 selects 5; at most 10)")
	cmd.Flags().IntVar(&nodes, "nodes", 0, "nodes to list, the job included (0 selects 500; at most 2000)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit the tree as JSON (root, nodes, truncated) instead of text")
	return cmd
}

// writeTreeNode writes n and the nodes listed under it, one line each, indented two spaces
// a level: the job's id, kind, state, how many children it has, and the job it follows
// (source), which is empty for the root and for a child. What follows a job comes before its
// children.
func writeTreeNode(w io.Writer, s screen, n flywheel.JobTreeNode, source string) {
	follows := ""
	if source != "" {
		follows = "  follows " + source
	}
	_, _ = fmt.Fprintf(w, "%s%s  %s  %s  children: %d%s\n", strings.Repeat("  ", n.Depth), n.ID, n.Kind,
		s.paint(stateColor(flywheel.JobState(n.State)), n.State), n.ChildCount, follows)
	for _, c := range n.Continuations {
		writeTreeNode(w, s, c, n.ID)
	}
	for _, c := range n.Children {
		writeTreeNode(w, s, c, "")
	}
}

// newJobsHistoryCmd prints a job's control history through ListAudit, newest
// first: who retried, cancelled, paused, resumed, or replayed it, and why.
func newJobsHistoryCmd(configPath *string) *cobra.Command {
	var (
		cursor string
		limit  int
		asJSON bool
	)
	cmd := &cobra.Command{
		Use:   "history <job-id>",
		Short: "Show who changed a job, and why, newest first",
		Long: `Print the job's control history, newest first: one line per change a
control made to it, with when it ran (UTC), what it did, who ran it, through
which source, and the reason they gave. The history outlives the job.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			page, err := flywheel.ListAudit(cmd.Context(), db.ex, flywheel.ListAuditParams{
				TargetType: flywheel.AuditTargetJob, TargetID: args[0], Cursor: cursor, Limit: limit,
			})
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), page)
			}
			t := newTable(cmd.OutOrStdout(), "WHEN", "ACTION", "ACTOR", "SOURCE", "REASON")
			for _, e := range page.Entries {
				t.row(e.CreatedAt.UTC().Format(time.RFC3339), e.Action,
					actorLabel(e.Actor), orDash(e.Actor.Source), orDash(e.Actor.Reason))
			}
			if err := t.flush(); err != nil {
				return err
			}
			if page.NextCursor != "" {
				_, _ = fmt.Fprintf(cmd.OutOrStdout(), "next: --cursor %s\n", page.NextCursor)
			}
			return nil
		},
	}
	cmd.Flags().StringVar(&cursor, "cursor", "", "read the next page: the cursor printed under the previous one")
	cmd.Flags().IntVar(&limit, "limit", 50, "maximum entries (at most 200)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit the page as JSON (entries, next_cursor) instead of a table")
	return cmd
}

// newJobsLogsCmd builds `flywheel jobs logs <run-id>`: the lines one attempt's
// worker logged, as a Runner with CaptureLogs kept them.
func newJobsLogsCmd(configPath *string) *cobra.Command {
	var (
		after  int
		level  string
		limit  int
		asJSON bool
	)
	cmd := &cobra.Command{
		Use:   "logs <run-id>",
		Short: "Show the lines a worker logged during one attempt",
		Long: `Print the lines one attempt's worker logged through its job's logger, in order:
its sequence number, when it was logged (UTC), its level, its message, and its
attributes as JSON. Lines are kept only by a Runner with CaptureLogs set, and
reach the database on the attempt's heartbeat and once after it ends. The run
id is a run's id, as jobs inspect lists it. Page on with --after set to the last
sequence number printed.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			p := flywheel.ListRunLogsParams{AfterSeq: after, Limit: limit}
			if level != "" {
				var floor slog.Level
				if err := floor.UnmarshalText([]byte(level)); err != nil {
					return fmt.Errorf("--level wants debug, info, warn, or error, got %q", level)
				}
				p.MinLevel = &floor
			}
			_, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			lines, err := flywheel.ListRunLogs(cmd.Context(), db.ex, args[0], p)
			if err != nil {
				return err
			}
			if asJSON {
				return writeJSON(cmd.OutOrStdout(), lines)
			}
			t := newTable(cmd.OutOrStdout(), "SEQ", "TIME", "LEVEL", "MESSAGE", "ATTRS")
			for _, l := range lines {
				attrs := "-"
				if len(l.Attrs) > 0 {
					attrs = string(l.Attrs)
				}
				t.row(l.Seq, l.LoggedAt.UTC().Format("2006-01-02T15:04:05.000Z"), l.Level, l.Message, attrs)
			}
			return t.flush()
		},
	}
	cmd.Flags().IntVar(&after, "after", 0, "print the lines after this sequence number")
	cmd.Flags().StringVar(&level, "level", "", "print only lines at or above this level: debug, info, warn, or error")
	cmd.Flags().IntVar(&limit, "limit", flywheel.MaxReadLimit, "maximum lines (at most 200)")
	cmd.Flags().BoolVar(&asJSON, "json", false, "emit the lines as JSON instead of a table")
	return cmd
}

// actorLabel renders an actor as history prints it: <type>:<id>, or the type
// alone when the actor has no id, as the system has none.
func actorLabel(a flywheel.Actor) string {
	if a.ID == "" {
		return string(a.Type)
	}
	return string(a.Type) + ":" + a.ID
}

// writeJobDetail writes a job's detail and its runs as text: the job's fields,
// those it does not carry left out, then its metadata and args as stored, then
// the run count, the run table, and each run's captured error and output. The
// state says so when the job still waits at now though its expiry has passed.
func writeJobDetail(out io.Writer, job flywheel.JobDetail, runs []flywheel.JobRunView, now time.Time) error {
	var (
		fields [][2]string
		widest int
	)
	field := func(label, value string) {
		fields = append(fields, [2]string{label + ":", value})
		widest = max(widest, len(label)+1)
	}
	field("kind", job.Kind)
	field("queue", job.Queue)
	state := screenFor(out).paint(stateColor(flywheel.JobState(job.State)), job.State)
	if job.CancelPending {
		state += " (cancel pending)"
	}
	if waitsPastItsExpiry(job.JobView, now) {
		state += " (it has expired, and waits for the scheduler to end it)"
	}
	field("state", state)
	if job.Limit != nil {
		field("limit", job.Limit.String())
	}
	if job.Hold != nil {
		field("held", describeHold(*job.Hold, now))
	}
	field("attempt", fmt.Sprintf("%d/%d", job.Attempt, job.MaxAttempts))
	field("priority", strconv.Itoa(job.Priority))
	field("enqueued", localTime(job.EnqueuedAt))
	field("scheduled", localTime(job.ScheduledAt))
	if job.ExpiresAt != nil {
		field("expires", localTime(*job.ExpiresAt))
	}
	if job.FinalizedAt != nil {
		field("finalized", localTime(*job.FinalizedAt))
	}
	if len(job.Tags) > 0 {
		field("tags", strings.Join(job.Tags, ", "))
	}
	if job.UniqueKey != "" {
		field("unique key", job.UniqueKey)
	}
	if job.UniqueActiveKey != "" {
		field("unique active key", job.UniqueActiveKey)
	}
	if job.TimeoutMs != nil {
		field("timeout", (time.Duration(*job.TimeoutMs) * time.Millisecond).String())
	}
	if job.LeasedUntil != nil {
		field("leased until", localTime(*job.LeasedUntil))
	}
	if job.Ended != nil {
		field("follows", fmt.Sprintf("%s (%s, %s)", job.SourceJobID, job.Ended.Kind, job.Ended.Reason))
	}
	if len(job.OnEnd) > 0 {
		field("when it ends", nextJobs(job.OnEnd))
	}
	if len(job.OnChildrenEnd) > 0 {
		field("when its children end", nextJobs(job.OnChildrenEnd))
	}
	// The payloads, as stored, each on a line of its own.
	field("metadata", string(job.Metadata))
	if job.ArgsOmitted {
		field("args", fmt.Sprintf("omitted (%d bytes; raise --max-args-bytes to show)", job.ArgsBytes))
	} else {
		field("args", string(job.Args))
	}
	field("runs", strconv.Itoa(len(runs)))

	// The values line up past the widest label this job shows.
	_, _ = fmt.Fprintf(out, "Job %s\n", job.ID)
	for _, f := range fields {
		_, _ = fmt.Fprintf(out, "  %-*s %s\n", widest, f[0], f[1])
	}

	t := newTable(out, "  RUN ID", "OUTCOME", "EXECUTOR", "STARTED")
	for _, r := range runs {
		t.row("  "+r.ID, outcomeCell(r.Outcome), orDash(r.ExecutorClass), r.StartedAt.Local().Format("15:04:05"))
	}
	if err := t.flush(); err != nil {
		return err
	}
	// Show the captured output and error for runs that recorded them — for the
	// exec/shell/python/mage workers this is the command's stdout/stderr and
	// exit code, the reason you ran it durably in the first place.
	for _, r := range runs {
		hasErr := r.Error != nil && *r.Error != ""
		if !hasErr && len(r.Output) == 0 {
			continue
		}
		_, _ = fmt.Fprintf(out, "\n  run %s (%s):\n", r.ID, r.Outcome)
		if hasErr {
			_, _ = fmt.Fprintf(out, "    error:  %s\n", *r.Error)
		}
		if len(r.Output) > 0 {
			_, _ = fmt.Fprintf(out, "    output: %s\n", string(r.Output))
		}
	}
	return nil
}

// waitsPastItsExpiry reports whether job still waits at now though its expiry has passed. No
// runner starts it any more, and its state changes with the next expiry pass.
func waitsPastItsExpiry(job flywheel.JobView, now time.Time) bool {
	state := flywheel.JobState(job.State)
	return job.ExpiresAt != nil && !job.ExpiresAt.After(now) &&
		state != flywheel.StateRunning && slices.Contains(flywheel.NonTerminalStates(), state)
}

// newJobsRetryCmd returns a job to available through RetryJobWithOptions. With
// no flag it retries only a job that is still waiting; --force admits a terminal
// job, and --allow-running a running one.
func newJobsRetryCmd(configPath *string) *cobra.Command {
	var (
		force, allowRunning bool
		reason              string
	)
	cmd := &cobra.Command{
		Use:   "retry <job-id>",
		Short: "Return a job to available so it runs again",
		Long: `A waiting, failed, paused, or held job returns to available. A terminal job
(succeeded, cancelled, discarded, expired) needs --force. A cancelled or expired
job whose attempt still runs is refused until that attempt returns. A running job is
refused: wait for it to finish, or pass --allow-running to re-queue it while its
current attempt keeps running; that attempt's result is then discarded, and the
work runs twice. An expiry that has passed is cleared, so that the job can run.`,
		Args: cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			opts := flywheel.RetryOpts{Force: force, AllowRunning: allowRunning}
			retry := func(ctx context.Context, db flywheel.Executor, id string) error {
				err := flywheel.RetryJobWithOptions(ctx, db, id, opts)
				if errors.Is(err, flywheel.ErrJobTerminal) && !force {
					return fmt.Errorf("%w: pass --force to retry it", err)
				}
				return describeCollision(err)
			}
			return mutateJob(cmd, *configPath, args[0], reason, retry, "retried")
		},
	}
	cmd.Flags().BoolVar(&force, "force", false, "retry a job that reached a terminal state")
	cmd.Flags().BoolVar(&allowRunning, "allow-running", false,
		"re-queue a running job; its current attempt keeps running and its result is discarded")
	addReasonFlag(cmd, &reason)
	return cmd
}

// newJobsCancelCmd cancels a job.
func newJobsCancelCmd(configPath *string) *cobra.Command {
	var reason string
	cmd := &cobra.Command{
		Use:   "cancel <job-id>",
		Short: "Move a job to the terminal cancelled state",
		Args:  cobra.ExactArgs(1),
		RunE: func(cmd *cobra.Command, args []string) error {
			return mutateJob(cmd, *configPath, args[0], reason, flywheel.CancelJob, "cancelled")
		},
	}
	addReasonFlag(cmd, &reason)
	return cmd
}

// addReasonFlag adds --reason to a control command.
func addReasonFlag(cmd *cobra.Command, reason *string) {
	cmd.Flags().StringVar(reason, "reason", "", "why you are running it; recorded in the history")
}

// mutateJob runs a job control (retry, cancel, reschedule, priority, pause,
// resume, delete) as the operating-system user, with reason, and reports the
// result.
func mutateJob(
	cmd *cobra.Command, configPath, id, reason string, mutate func(context.Context, flywheel.Executor, string) error, verb string,
) error {
	_, db, err := loadAndOpen(cmd.Context(), configPath)
	if err != nil {
		return err
	}
	defer db.close()
	if err := mutate(flywheel.WithActor(cmd.Context(), operatorActor(reason)), db.ex, id); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(cmd.OutOrStdout(), "%s %s\n", verb, id)
	return nil
}

// formatJobCount renders a count as `jobs count` prints it: the exact count,
// or the cap with a plus past it, and the estimate when the database gave one.
func formatJobCount(c flywheel.JobCount) string {
	switch {
	case !c.Capped:
		return strconv.FormatInt(c.N, 10)
	case c.Estimate > 0:
		return fmt.Sprintf("%d+ (estimate %d)", c.N, c.Estimate)
	default:
		return fmt.Sprintf("%d+", c.N)
	}
}

// writeJSON encodes v as indented JSON to w.
func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}

// nextJobs names the kinds of a list of continuations, each with the queue it names, if
// any, and the end it follows: "refund_invoice (failure, by its kind), email_receipt on
// mail (success)". The first is one that the job's own kind declares.
func nextJobs(list []flywheel.ContinuationView) string {
	names := make([]string, len(list))
	for i, next := range list {
		name := next.Kind
		if next.Queue != "" {
			name += " on " + next.Queue
		}
		by := ""
		if next.FromKind {
			by = ", by its kind"
		}
		names[i] = fmt.Sprintf("%s (%s%s)", name, next.On, by)
	}
	return strings.Join(names, ", ")
}

// orDash returns s, or "-" when s is empty (the wildcard executor class).
func orDash(s string) string {
	if s == "" {
		return "-"
	}
	return s
}
