package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"strings"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/workers"
	"github.com/spf13/cobra"
)

// newDoctorCmd builds `flywheel doctor`: validate the config as serve would, open
// and ping the database, bring the schema up to date (reporting what that changed,
// the schema version, and any difference from the runtime's tables), and print
// the effective settings, the index parity, how the declared schedules compare
// with the database, what is off with the secrets, with the limits and with the nodes
// beside it, and the stats rollup's lag — a one-shot health check before installing
// the daemon or after an upgrade.
func newDoctorCmd(configPath *string) *cobra.Command {
	return &cobra.Command{
		Use:   "doctor",
		Short: "Validate config, check and upgrade the database, and print effective settings",
		Long: "Validate the config, bring the database's schema up to date, and print the effective settings.\n\n" +
			"On SQLite, a schema that is already up to date is only read. One that is not is migrated, which also\n" +
			"rewrites in UTC any time an earlier release stored in another zone: stop that release's processes\n" +
			"first, since they would misread the rewritten times.\n\n" +
			"It notes the limits that jobs name and no rule has, and the nodes that run an older release beside this\n" +
			"one. It sees only the nodes that register (NodeConfig.RegistryInterval), which serve's does not.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()
			return runDoctor(cmd.Context(), cmd.OutOrStdout(), *configPath, cfg, db.ex, db.driver)
		},
	}
}

// runDoctor performs the health check against an already-open db and writes the
// effective-settings report to out. It is the testable core of the doctor command,
// so its database-error branches can be driven with an injected executor.
//
// It first validates the config exactly as serve does — by checking its schedules
// against its secrets and building the Node serve would run over db and driver,
// which does no I/O — so a config serve would refuse, a malformed schedule above
// all, fails the check before the database is touched, the way a config LoadConfig
// rejects does.
//
// The schema is migrated when it needs to be (doctorMigrates), and is inspected
// before that, so the report says what the
// upgrade added — the one place an operator sees, after deploying a new release,
// exactly which columns and tables it brought. After Migrate it reports the
// recorded schema version and inspects the schema strictly: a difference the
// runtime works with unchanged, such as a uuid id column, is listed as
// information, and one that changes how the runtime behaves fails the check
// with a SchemaIncompatibleError naming it. A database that an older release has migrated
// since fails with ErrSchemaOutdated instead, and is left alone (migrateOnStart).
//
// The schedules are compared with the database and their drift reported, but
// drift does not fail the check: serve repairs every kind of it on its next start
// or reload, and an inactive declared schedule may be an operator's deliberate
// `schedule disable`. A fresh install, where doctor runs before serve, shows every
// schedule missing. The notes on the secrets (describeSecrets), the limits (describeLimits)
// and the nodes (describeNodes) fail nothing either. But a node of an older release fails it, once
// all is said, while jobs are under limits, since such a node does harm to them.
func runDoctor(
	ctx context.Context, out io.Writer, configPath string, cfg *Config, db flywheel.Executor, driver flywheel.Driver,
) error {
	if err := validateServeConfig(cfg, db, driver); err != nil {
		return fmt.Errorf("config: %w", err)
	}
	if err := pingDB(ctx, db); err != nil {
		return fmt.Errorf("database unreachable: %w", err)
	}
	gaps, err := flywheel.InspectSchema(ctx, db)
	if err != nil {
		return fmt.Errorf("schema inspection failed: %w", err)
	}
	recorded, err := flywheel.SchemaVersion(ctx, db)
	if err != nil {
		return fmt.Errorf("schema check failed: %w", err)
	}
	needed, err := doctorMigrates(ctx, db, recorded, gaps)
	if err != nil {
		return fmt.Errorf("schema check failed: %w", err)
	}
	if needed {
		if err := migrateOnStart(ctx, db); err != nil {
			return fmt.Errorf("schema check failed: %w", err)
		}
	}
	version, err := flywheel.SchemaVersion(ctx, db)
	if err != nil {
		return fmt.Errorf("schema check failed: %w", err)
	}
	differences, err := flywheel.InspectSchemaWithOptions(ctx, db, flywheel.InspectSchemaOpts{Strict: true})
	if err != nil {
		return fmt.Errorf("schema check failed: %w", err)
	}
	compatible, incompatible := splitDifferences(differences)
	if len(incompatible) > 0 {
		return fmt.Errorf("schema check failed: %w", &flywheel.SchemaIncompatibleError{Drift: incompatible})
	}
	indexDrift, err := flywheel.InspectIndexes(ctx, db)
	if err != nil {
		return fmt.Errorf("index check failed: %w", err)
	}
	specs, err := scheduleSpecs(cfg)
	if err != nil {
		return fmt.Errorf("schedule check failed: %w", err)
	}
	periodics, err := flywheel.ListPeriodics(ctx, db)
	if err != nil {
		return fmt.Errorf("schedule check failed: %w", err)
	}
	schedules, undeclared := compareSchedules(specs, periodics), undeclaredSchedules(cfg, periodics)
	secretNotes, err := describeSecrets(cfg)
	if err != nil {
		return fmt.Errorf("secrets check failed: %w", err)
	}

	limits, err := flywheel.ListLimits(ctx, db)
	if err != nil {
		return fmt.Errorf("limits check failed: %w", err)
	}
	limitSummary, unruled := describeLimits(limits)
	oldLimiter, err := oldLimiterLeft(ctx, db)
	if err != nil {
		return fmt.Errorf("limits check failed: %w", err)
	}
	nodes, older, err := describeNodes(ctx, db)
	if err != nil {
		return fmt.Errorf("nodes check failed: %w", err)
	}
	harmed := false // by an older node
	if len(older) > 0 {
		if harmed, err = jobsUnderLimits(ctx, db, limits); err != nil {
			return fmt.Errorf("nodes check failed: %w", err)
		}
	}

	_, _ = fmt.Fprintln(out, "flywheel doctor:")
	_, _ = fmt.Fprintf(out, "  config:       %s\n", configPath)
	_, _ = fmt.Fprintf(out, "  database:     %s (reachable, schema OK)\n", dbLabel(cfg))
	_, _ = fmt.Fprintf(out, "  schema:       %s\n", describeSchemaChange(gaps))
	_, _ = fmt.Fprintf(out, "  version:      %d\n", version)
	_, _ = fmt.Fprintf(out, "  differences:  %s\n", describeDifferences(compatible))
	for _, d := range compatible {
		_, _ = fmt.Fprintf(out, "    - %s\n", d)
	}
	_, _ = fmt.Fprintf(out, "  indexes:      %s\n", describeIndexDrift(indexDrift))
	if isSQLite(cfg) {
		_, _ = fmt.Fprintf(out, "  sqlite:       WAL, busy_timeout=5000ms\n")
	}
	_, _ = fmt.Fprintf(out, "  queues:       %v\n", cfg.Runtime.Queues)
	_, _ = fmt.Fprintf(out, "  runners:      %s\n", cfg.Runtime.describeRunners(dialectOfExecutor(db)))
	_, _ = fmt.Fprintf(out, "  concurrency:  %d per runner\n", cfg.Runtime.Concurrency)
	_, _ = fmt.Fprintf(out, "  lease:        %s\n", cfg.Runtime.Lease.Std())
	_, _ = fmt.Fprintf(out, "  poll:         %s\n", cfg.Runtime.PollInterval.Std())
	_, _ = fmt.Fprintf(out, "  stats_rollup: %s\n", describeRollupSetting(cfg.Runtime.statsRollupInterval()))
	_, _ = fmt.Fprintf(out, "  schedules:    %s\n",
		schedules.summary(len(specs), cfg.Runtime.scheduleReconcileInterval() <= 0))
	for i := range cfg.Schedules {
		s := cfg.Schedules[i]
		when := s.Cron
		if when == "" {
			when = "every " + s.Every.Std().String()
		}
		line := fmt.Sprintf("    - %-20s %-5s %s", s.Slug, s.Worker, when)
		if note := schedules.notes[i]; note != "" {
			line += "  " + note
		}
		_, _ = fmt.Fprintln(out, line)
	}
	if n := len(undeclared); n > 0 {
		pronoun := "it"
		if n > 1 {
			pronoun = "them"
		}
		_, _ = fmt.Fprintf(out, "  undeclared:   %d active (%s): serve disables %s on its next start or reload\n",
			n, strings.Join(undeclared, ", "), pronoun)
	}
	_, _ = fmt.Fprintf(out, "  secrets:      %d declared\n", len(cfg.Secrets))
	printNotes(out, secretNotes)
	_, _ = fmt.Fprintf(out, "  limits:       %s\n", limitSummary)
	printNotes(out, unruled)
	if oldLimiter {
		_, _ = fmt.Fprintln(out, "  old limiter:  this release doesn't use limiter_buckets and limiter_holds: drop both once no process of v0.53.1 or older runs")
	}
	_, _ = fmt.Fprintf(out, "  nodes:        %s\n", nodes)
	printNotes(out, older)

	health, err := flywheel.SampleQueueHealth(ctx, db)
	if err != nil {
		return fmt.Errorf("queue health check failed: %w", err)
	}
	_, _ = fmt.Fprintf(out, "  queue:        ready=%d in-flight=%d lag=%s\n",
		health.Ready, health.InFlight, formatLag(health.OldestReadyAge))

	rollup, err := describeRollupLag(ctx, db)
	if err != nil {
		return fmt.Errorf("stats rollup check failed: %w", err)
	}
	_, _ = fmt.Fprintf(out, "  stats:        %s\n", rollup)
	if harmed {
		_, _ = fmt.Fprintln(out, "  status:       FAILED")
		return errors.New("a node of an older release runs while jobs are under limits: stop it")
	}
	_, _ = fmt.Fprintln(out, "  status:       OK")
	return nil
}

// printNotes writes notes below the line that they are about.
func printNotes(out io.Writer, notes []string) {
	for _, note := range notes {
		_, _ = fmt.Fprintf(out, "    - %s\n", note)
	}
}

// describeLimits says how many of limits, which is what ListLimits returns, have a rule, and returns the
// names of those that are in use and have none: a misspelling, or a rule that nobody declared. One of
// which only some keys have a rule isn't among them, since somebody meant that.
func describeLimits(limits []flywheel.LimitInfo) (summary string, unruled []string) {
	for _, l := range limits {
		if l.Source == "" && l.KeyOverrides == 0 {
			unruled = append(unruled, l.Name)
		}
	}
	const leftOut = "(jobs due later, or paused, left out)" // whose names ListLimits doesn't know
	if len(limits) == 0 {
		return "none in use " + leftOut, nil
	}
	summary = fmt.Sprintf("%d with a rule; ", len(limits)-len(unruled))
	switch len(unruled) {
	case 0:
		return summary + "none in use without one " + leftOut, nil
	case 1:
		return summary + "1 in use without one " + leftOut + ", so its jobs run unlimited:", unruled
	}
	return summary + fmt.Sprintf("%d in use without one ", len(unruled)) + leftOut + ", so their jobs run unlimited:", unruled
}

// jobsUnderLimits reports whether a job is held, or runs or is ready to under one of limits.
func jobsUnderLimits(ctx context.Context, db flywheel.Executor, limits []flywheel.LimitInfo) (bool, error) {
	held, err := flywheel.CountJobsWithOptions(ctx, db, flywheel.JobQuery{
		HoldReasons: []flywheel.HoldReason{flywheel.HoldDue, flywheel.HoldLimit},
	}, flywheel.CountOpts{Cap: 1})
	if err != nil || held.N > 0 {
		return err == nil, err
	}
	for _, l := range limits {
		keys, err := flywheel.ListLimitKeys(ctx, db, flywheel.LimitKeysParams{Name: l.Name, Limit: 1})
		if err != nil || len(keys.Items) > 0 {
			return err == nil, err
		}
	}
	return false, nil
}

// oldLimiterLeft reports whether the tables in which v0.53.1 and older releases keep a limiter have
// something in them. A new database has them too, and empty, and a host may have dropped them.
func oldLimiterLeft(ctx context.Context, db flywheel.Executor) (left bool, err error) {
	query := `SELECT count(*) FROM sqlite_master WHERE type = 'table' AND name = 'limiter_buckets'`
	if dialectOfExecutor(db) == flywheel.DialectPostgres {
		query = `SELECT count(*) FROM pg_class WHERE oid = to_regclass('limiter_buckets')`
	}
	var n int64
	if err := db.QueryRow(ctx, query).Scan(&n); err != nil || n == 0 {
		return false, err
	}
	err = db.QueryRow(ctx, `SELECT count(*) FROM limiter_buckets`).Scan(&n)
	return n > 0, err
}

// describeNodes says how many registered nodes are live, and returns a note for each that runs an older
// release of go-flywheel than this one. Such a release must not run beside this one: it doesn't know
// that a held job is unfinished. It is told by what it doesn't write: every node of this release or a
// later one says which it runs (flywheel.NodeInfo.RuntimeVersion).
//
// It can't see a process that registers no node, as `flywheel serve` doesn't, nor a Runner or a
// Scheduler outside a Node, and it looks at the newest nodes alone, flywheel.MaxReadLimit of them. So
// that it finds nothing is no proof that there is none.
func describeNodes(ctx context.Context, db flywheel.Executor) (summary string, older []string, err error) {
	nodes, err := flywheel.ListNodes(ctx, db, flywheel.ListNodesParams{Limit: flywheel.MaxReadLimit})
	if err != nil {
		return "", nil, err
	}
	live := 0
	for _, n := range nodes {
		if n.Stale {
			continue
		}
		live++
		if n.RuntimeVersion == "" {
			older = append(older, fmt.Sprintf("%s on %s runs a release of go-flywheel before this one. "+
				"It takes a held job for a finished one, so what follows a group can start too early, and a job can pass its limit. "+
				"Stop it, and run this release alone", n.ID, n.Host))
		}
	}
	if live == 0 {
		return "none registered", nil, nil
	}
	return fmt.Sprintf("%d live", live), older, nil
}

// describeSecrets returns what an operator should know about the config's secrets:
// each one that a job started from this shell would not find, or whose value is too
// short to mask, and each place where a schedule seems to hold one in plain text, or
// names one to no effect. No note holds a value, and none fails the check: the
// daemon's environment is not this shell's, and a name can mislead.
func describeSecrets(cfg *Config) ([]string, error) {
	var notes []string
	if cfg.Runtime.runsRunner() {
		secrets, err := workers.NewSecrets(cfg.Secrets)
		if err != nil {
			return nil, err
		}
		for _, problem := range secrets.Check() {
			notes = append(notes, problem.Error()+", seen from this shell; the daemon's environment may differ")
		}
	}
	return append(notes, scheduleSecretNotes(cfg)...), nil
}

// scheduleReport is doctor's comparison of the declared schedules with the
// job_periodics rows serve keeps in line with them.
type scheduleReport struct {
	// notes holds one entry per declared schedule, in config order: empty when
	// its row matches, else what is wrong and what serve does about it.
	notes []string
	// missing, inactive, and differs count the declared schedules in each state;
	// one schedule can be both inactive and different.
	missing, inactive, differs int
}

// compareSchedules compares the declared specs with the database's periodic
// rows. Each spec is checked for a missing, inactive, or differing row.
func compareSchedules(specs []flywheel.PeriodicSpec, rows []flywheel.PeriodicView) scheduleReport {
	bySlug := make(map[string]*flywheel.PeriodicView, len(rows))
	for i := range rows {
		bySlug[rows[i].Slug] = &rows[i]
	}
	report := scheduleReport{notes: make([]string, len(specs))}
	for i, spec := range specs {
		row, ok := bySlug[spec.Slug]
		if !ok {
			report.missing++
			report.notes[i] = "[not in database: serve creates it]"
			continue
		}
		var notes []string
		if !row.Active {
			report.inactive++
			notes = append(notes, "[inactive: serve re-activates it on its next start or reload]")
		}
		if fields := scheduleDrift(spec, row); len(fields) > 0 {
			report.differs++
			notes = append(notes, "[differs ("+strings.Join(fields, ", ")+"): serve updates it on its next start or reload]")
		}
		report.notes[i] = strings.Join(notes, " ")
	}
	return report
}

// summary renders the schedules line: the declared count first, then either
// "in sync" or how many are missing, inactive, or differ, and a note when serve
// will not re-create a schedule deleted while it runs.
func (r scheduleReport) summary(declared int, repairOff bool) string {
	var drift []string
	for _, c := range []struct {
		n    int
		what string
	}{{r.missing, "missing"}, {r.inactive, "inactive"}, {r.differs, "differs"}} {
		if c.n > 0 {
			drift = append(drift, fmt.Sprintf("%d %s", c.n, c.what))
		}
	}
	line := fmt.Sprintf("%d declared", declared)
	if len(drift) == 0 {
		line += ", in sync"
	} else {
		line += " (" + strings.Join(drift, ", ") + ")"
	}
	if repairOff {
		line += "; drift repair off"
	}
	return line
}

// defaultScheduleQueue is the queue a schedule whose config sets none lands on:
// PeriodicSpec documents an empty Queue as "periodic", and that is what serve's
// apply writes to the row.
const defaultScheduleQueue = "periodic"

// scheduleDrift names the fields in which a declared spec and its database row
// differ: the kind, the schedule (a cron expression, or an interval in whole
// seconds), the queue — the default one when the config sets none, since
// that is what serve's apply writes — and the policies, as one "policy": the
// overlap and catch-up policies, an empty one on either side read as its
// default, and the catch-up cap. The args are not compared: PeriodicView does
// not carry them.
func scheduleDrift(spec flywheel.PeriodicSpec, row *flywheel.PeriodicView) []string {
	var fields []string
	if row.Kind != spec.Kind {
		fields = append(fields, "kind")
	}
	if spec.Every > 0 {
		if row.Cron != "" || row.IntervalSeconds != int(spec.Every.Seconds()) {
			fields = append(fields, "schedule")
		}
	} else if row.Cron != spec.Cron || row.IntervalSeconds != 0 {
		fields = append(fields, "schedule")
	}
	queue := spec.Queue
	if queue == "" {
		queue = defaultScheduleQueue
	}
	if row.Queue != queue {
		fields = append(fields, "queue")
	}
	if overlapOrDefault(spec.Overlap) != overlapOrDefault(row.Overlap) ||
		catchUpOrDefault(spec.CatchUp) != catchUpOrDefault(row.CatchUp) || spec.MaxCatchUp != row.MaxCatchUp {
		fields = append(fields, "policy")
	}
	return fields
}

// overlapOrDefault is p, or the default overlap policy when p is empty.
func overlapOrDefault(p flywheel.OverlapPolicy) flywheel.OverlapPolicy {
	if p == "" {
		return flywheel.OverlapAllow
	}
	return p
}

// catchUpOrDefault is p, or the default catch-up policy when p is empty.
func catchUpOrDefault(p flywheel.CatchUpPolicy) flywheel.CatchUpPolicy {
	if p == "" {
		return flywheel.CatchUpMissed
	}
	return p
}

// describeSchemaChange renders what Migrate did to the schema, given the gaps
// inspected before it: "up to date" when nothing was missing, or the tables and
// columns it brought.
func describeSchemaChange(gaps []flywheel.SchemaDrift) string {
	if len(gaps) == 0 {
		return "up to date"
	}
	return "upgraded (added " + describeAdded(gaps) + ")"
}

// doctorMigrates reports whether doctor has a schema to migrate, given its
// version and the gaps inspected.
//
// On SQLite it leaves an up-to-date one alone, because a Migrate there also
// rewrites in UTC the times an earlier release stored in another zone, and an
// earlier release's binary still running on the file would then compare them
// wrongly: a diagnostic must not reclaim a live lease. On PostgreSQL a Migrate
// of an up-to-date schema only reads, and it repairs the storage parameters,
// which nothing here inspects.
func doctorMigrates(ctx context.Context, db flywheel.Executor, version int, gaps []flywheel.SchemaDrift) (bool, error) {
	dialect := dialectOfExecutor(db)
	if dialect != flywheel.DialectSQLite || len(gaps) > 0 {
		return true, nil
	}
	files, err := flywheel.Migrations(string(dialect))
	if err != nil {
		return false, err
	}
	names, err := fs.Glob(files, "*.sql")
	if err != nil {
		return false, err
	}
	if version < len(names) {
		return true, nil
	}
	drift, err := flywheel.InspectIndexes(ctx, db)
	return len(drift) > 0, err
}

// splitDifferences separates a strict schema inspection into the differences
// the runtime works with unchanged and the ones it does not.
func splitDifferences(drift []flywheel.SchemaDrift) (compatible, incompatible []flywheel.SchemaDrift) {
	for _, d := range drift {
		if d.Compatible {
			compatible = append(compatible, d)
		} else {
			incompatible = append(incompatible, d)
		}
	}
	return compatible, incompatible
}

// describeDifferences renders the compatible differences a strict inspection
// found: "none", or how many there are. They are information, not a failure:
// the runtime's SQL works on them unchanged.
func describeDifferences(compatible []flywheel.SchemaDrift) string {
	if len(compatible) == 0 {
		return "none"
	}
	return fmt.Sprintf("%d compatible, which the runtime works with unchanged:", len(compatible))
}

// describeIndexDrift renders the post-migrate index parity: "in sync" when every
// runtime index is installed with the runtime's definition.
func describeIndexDrift(drift []flywheel.IndexDrift) string {
	if len(drift) == 0 {
		return "in sync"
	}
	names := make([]string, len(drift))
	for i, d := range drift {
		names[i] = d.Name
	}
	return fmt.Sprintf("%d drifted (%s)", len(drift), strings.Join(names, ", "))
}

// describeRollupSetting renders the effective runtime.stats_rollup cadence.
func describeRollupSetting(interval time.Duration) string {
	if interval <= 0 {
		return "off"
	}
	return "every " + interval.String() + " (in serve)"
}

// describeRollupLag reports how far the hourly stats rollup trails now. It reads
// the watermark through a one-hour Stats read with no raw cap, which returns it
// as Coverage.RolledThrough at the cost of one primary-key probe and a short raw
// aggregate.
func describeRollupLag(ctx context.Context, db flywheel.Executor) (string, error) {
	now, err := databaseNow(ctx, db)
	if err != nil {
		return "", err
	}
	res, err := flywheel.Stats(ctx, db, flywheel.StatsParams{From: now.Add(-time.Hour), To: now, MaxRawSpan: -1})
	if err != nil {
		return "", err
	}
	through := res.Coverage.RolledThrough
	if through.IsZero() {
		return "rollup not run yet", nil
	}
	lag := max(now.Sub(through), 0)
	return fmt.Sprintf("rolled up through %s (lag %s)", through.Format(time.RFC3339), lag.Round(time.Second)), nil
}

// pingDB verifies the database is reachable by running a trivial statement
// through the executor, as the node's readiness check does.
func pingDB(ctx context.Context, db flywheel.Executor) error {
	var one int
	return db.QueryRow(ctx, "SELECT 1").Scan(&one)
}
