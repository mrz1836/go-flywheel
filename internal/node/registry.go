package node

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"runtime/debug"
	"slices"
	"strconv"
	"sync"
	"time"

	core "github.com/mrz1836/go-flywheel/internal/core"
	"github.com/mrz1836/go-foundation/ids"
)

// writeTimeout bounds a write made outside the heartbeat: the one that stamps
// a node's stop time, which runs after the caller's context has ended, and the
// one a change to its runners makes at once.
const writeTimeout = 5 * time.Second

// Node-row retention, applied by a registering Node that runs a Scheduler.
const (
	// defaultNodeRetention is how long a node's row is kept after its last
	// heartbeat when SchedulerConfig.NodeRetention is zero.
	defaultNodeRetention = 7 * 24 * time.Hour
	// nodePruneInterval is how often the prune runs after the one at start.
	nodePruneInterval = time.Hour
	// nodePruneBatch is the most rows one prune statement deletes.
	nodePruneBatch = 1000
)

// nodeRow is job_nodes as a registering Node writes it: one field per column,
// each named by insertNodeSQL. Its times are UTC, and Runners and Kinds hold
// JSON arrays as text, which PostgreSQL parses as jsonb.
type nodeRow struct {
	ID               string
	ExecutorID       string
	Host             string
	Version          string
	CommitHash       string
	StartedAt        time.Time
	HeartbeatAt      time.Time
	StoppedAt        *time.Time
	Scheduler        bool
	Draining         bool
	DrainRequestedAt *time.Time
	Runners          string
	Kinds            string
	RuntimeVersion   string
}

// The statements a registering Node runs, as plain SQL on its first runner's
// executor (RunnerConfig.DB), or with none its Scheduler's, each committing on
// its own. job_nodes has no soft delete: a prune deletes the rows.
const (
	// insertNodeSQL writes the node's row, every column of nodeRow named. Its
	// heartbeat ($7) is the %s: now, as core.NowSQL writes it.
	insertNodeSQL = `INSERT INTO job_nodes (id, executor_id, host, version, commit_hash, started_at, ` +
		`heartbeat_at, stopped_at, scheduler, draining, drain_requested_at, runners, kinds, runtime_version) ` +
		`VALUES ($1, $2, $3, $4, $5, $6, %s, $8, $9, $10, $11, $12, $13, $14)`
	// heartbeatNodeSQL writes a heartbeat: the drain state, the time ($2, the
	// %s, as core.NowSQL writes it), the runners' kinds, and the runners.
	heartbeatNodeSQL = `UPDATE job_nodes SET draining = $1, heartbeat_at = %s, kinds = $3, runners = $4 WHERE id = $5`
	// drainRequestedSQL reads when a drain was requested for the node, if one was.
	drainRequestedSQL = `SELECT drain_requested_at FROM job_nodes WHERE id = $1 LIMIT 1`
	// pruneNodesSQL deletes at most %d rows, lowest ids first, of nodes other
	// than the pruning one ($2) whose heartbeat is older than $1.
	pruneNodesSQL = `DELETE FROM job_nodes WHERE id IN ` +
		`(SELECT id FROM job_nodes WHERE heartbeat_at < $1 AND id <> $2 ORDER BY id LIMIT %d)`
	// stopNodeSQL writes the last heartbeat ($2) with the stop time ($5), each
	// a %s, as core.NowSQL writes it.
	stopNodeSQL = `UPDATE job_nodes SET draining = $1, heartbeat_at = %s, kinds = $3, runners = $4, ` +
		`stopped_at = %s WHERE id = $6`
)

// registration is a registering Node's row and its upkeep: the insert at
// start, a heartbeat every interval that also answers a drain request, a write
// at once when the node's runners change, the prune of old rows when the node's
// Scheduler leads, and the stop time when Run returns. A failed write is logged
// and retried at the next beat; it never stops the node or its runners.
type registration struct {
	db       core.Executor
	logger   *slog.Logger
	interval time.Duration
	// runners returns the runners the node hosts now, and drain stops them all
	// and refuses new ones, for a requested drain. Both take the Node's lock,
	// so a caller may hold mu but never the Node's lock.
	runners   func() []*hostedRunner
	drain     func()
	id        string
	executor  string
	host      string
	version   string
	commit    string
	scheduler bool
	// retention is how long another node's row is kept after its last
	// heartbeat; zero when the node runs no Scheduler, which prunes nothing.
	retention time.Duration
	// leader is the node's Scheduler, nil when it runs none: the prune runs only
	// while it leads.
	leader *core.Scheduler

	// mu guards what the writes change: whether Run has started and stopped
	// the row's upkeep, whether the row has been written, when the node started
	// (which a re-inserted row keeps), whether it is draining, and when it last
	// pruned, zero until it first does. It also orders the writes, so each one
	// reports the runners as of its own moment and none overwrites a later one.
	mu        sync.Mutex
	started   bool
	stopped   bool
	inserted  bool
	startedAt time.Time
	draining  bool
	lastPrune time.Time
}

// newRegistration builds a Node's registration, or nil when cfg leaves the node
// unregistered. Its executor identity follows the runtime's rule — host:pid,
// with "unknown" for a host that cannot be read — so it is the job_runs.executor_id
// its runners write. scheduler is the node's, nil without one; runners and drain
// are the Node's: what it hosts now, and how a requested drain stops it.
func newRegistration(
	cfg NodeConfig, logger *slog.Logger, scheduler *core.Scheduler, runners func() []*hostedRunner, drain func(),
) *registration {
	if cfg.RegistryInterval <= 0 {
		return nil
	}
	host, err := os.Hostname()
	if err != nil || host == "" {
		host = "unknown"
	}
	var retention time.Duration
	if cfg.Scheduler != nil {
		retention = cfg.Scheduler.NodeRetention
		if retention <= 0 {
			retention = defaultNodeRetention
		}
	}
	return &registration{
		db: core.WithSQLiteTimes(nodeDB(cfg)), logger: logger, interval: cfg.RegistryInterval,
		runners: runners, drain: drain, leader: scheduler,
		id: ids.NewID(), executor: host + ":" + strconv.Itoa(os.Getpid()), host: host,
		version: cfg.Version, commit: cfg.Commit, scheduler: cfg.Scheduler != nil,
		retention: retention,
	}
}

// develVersion is the release of a node whose program was built with no release of go-flywheel.
const develVersion = "devel"

// runtimeVersion is the release of go-flywheel that this process runs, as its build recorded it. It is
// never empty: a row without one was written by a release from before the column, which is how the
// two are told apart.
//
//nolint:gochecknoglobals // it can't change while the process runs
var runtimeVersion = sync.OnceValue(func() string {
	info, _ := debug.ReadBuildInfo()
	return runtimeVersionOf(info)
})

// runtimeVersionOf is runtimeVersion for a program that was built as info says, nil for nothing known.
func runtimeVersionOf(info *debug.BuildInfo) string {
	if info == nil {
		return develVersion
	}
	module := info.Main
	for _, dep := range info.Deps {
		if dep.Path == modulePath {
			module = *dep
		}
	}
	if module.Path != modulePath {
		return develVersion
	}
	if module.Replace != nil {
		module = *module.Replace
	}
	if module.Version == "" || module.Version == "(devel)" {
		return develVersion
	}
	return module.Version
}

// modulePath is the path of go-flywheel's module.
const modulePath = "github.com/mrz1836/go-flywheel"

// judgeSchema refuses a database whose job_nodes lacks a table or column the
// runtime declares, and one that an older release has migrated since, before any
// component starts and before the row says that one runs. drift and err are
// InspectSchema's answer on the node's database. An inspection that cannot run
// is not a verdict: it is logged, and the row's writes retry at each beat.
func (g *registration) judgeSchema(ctx context.Context, drift []core.SchemaDrift, err error) error {
	if err != nil {
		g.logger.WarnContext(ctx, "flywheel: node registry schema check failed", "error", err)
		return nil
	}
	drift = slices.DeleteFunc(slices.Clone(drift), func(d core.SchemaDrift) bool {
		return d.Table != "job_nodes" && d.Kind != core.SchemaDriftObsolete
	})
	if len(drift) == 0 {
		return nil
	}
	return fmt.Errorf("flywheel: node registry: %w", core.SchemaOutdatedError(drift))
}

// start writes the node's row: started and heartbeating now. The start is the
// database's now on PostgreSQL, read once, so every later re-insert of the row
// records the same start; when the read fails it is the process's, and the
// insert, which would fail too, is retried by the next heartbeat.
func (g *registration) start(ctx context.Context) {
	now, err := core.DatabaseNow(ctx, g.db)
	if err != nil {
		now = core.ProcessNow(ctx)
	}
	now = now.UTC()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.started, g.stopped = true, false
	g.startedAt = now
	g.insert(ctx, now)
}

// insert writes the row as of now, recording whether it landed: its heartbeat
// the database's now() on PostgreSQL, unless the context carries a clock
// (core.NowSQL). The caller holds mu.
func (g *registration) insert(ctx context.Context, now time.Time) {
	runners, kinds := g.rowRunners()
	row := nodeRow{
		ID: g.id, ExecutorID: g.executor, Host: g.host, Version: g.version, CommitHash: g.commit,
		StartedAt: g.startedAt, HeartbeatAt: now, Scheduler: g.scheduler, Draining: g.draining,
		Runners: runners, Kinds: kinds, RuntimeVersion: runtimeVersion(),
	}
	beat, beatArg := core.NowSQL(ctx, g.db, "$7", row.HeartbeatAt)
	_, err := g.db.Exec(ctx, fmt.Sprintf(insertNodeSQL, beat),
		row.ID, row.ExecutorID, row.Host, row.Version, row.CommitHash, row.StartedAt, beatArg,
		row.StoppedAt, row.Scheduler, row.Draining, row.DrainRequestedAt, row.Runners, row.Kinds, row.RuntimeVersion)
	if err != nil {
		g.logger.WarnContext(ctx, "flywheel: node registry heartbeat failed", "node_id", g.id, "error", err)
		return
	}
	g.inserted = true
}

// run prunes old rows once, when the node's Scheduler leads, then heartbeats
// the row every interval until ctx ends.
func (g *registration) run(ctx context.Context) error {
	g.mu.Lock()
	g.prune(ctx)
	g.mu.Unlock()
	ticker := time.NewTicker(g.interval)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
			g.beat(ctx)
		}
	}
}

// beat writes one heartbeat. It first answers a drain request: once one is
// recorded on the row, it stops every runner's claims and reports draining
// from this beat on. Then it writes the row, and prunes old rows when an hour
// has passed since the last prune, or none has run yet.
func (g *registration) beat(ctx context.Context) {
	g.mu.Lock()
	defer g.mu.Unlock()
	if g.stopped {
		return
	}
	now := core.ProcessNow(ctx).UTC()
	if !g.inserted {
		g.insert(ctx, now)
		return
	}
	if !g.draining {
		g.answerDrain(ctx)
	}
	g.update(ctx, now)
	if time.Since(g.lastPrune) >= nodePruneInterval {
		g.prune(ctx)
	}
}

// refresh writes the row at once, for a change to the node's runners, so the row does
// not wait for the next heartbeat to show it. The write ends with ctx, or after
// writeTimeout. ctx is the components' context, so a write that hangs is given up as
// they are told to stop, and doesn't keep stop from its own. It writes nothing before
// start, after stop or once ctx has ended: start and stop write the runners themselves.
// Like a beat, it reads the time once it
// holds mu, so the writes' heartbeats never go backwards.
func (g *registration) refresh(ctx context.Context) {
	writeCtx, cancel := context.WithTimeout(ctx, writeTimeout)
	defer cancel()
	g.mu.Lock()
	defer g.mu.Unlock()
	if !g.started || g.stopped || ctx.Err() != nil {
		return
	}
	now := core.ProcessNow(ctx).UTC()
	if !g.inserted {
		g.insert(writeCtx, now)
		return
	}
	g.update(writeCtx, now)
}

// update writes the time, the runners with their in-flight counts, their
// kinds, and the drain state, re-inserting the row when the update finds none.
// The time is the database's now() on PostgreSQL, unless the context carries a
// clock (core.NowSQL). The caller holds mu.
func (g *registration) update(ctx context.Context, now time.Time) {
	runners, kinds := g.rowRunners()
	beat, beatArg := core.NowSQL(ctx, g.db, "$2", now)
	updated, err := g.db.Exec(ctx, fmt.Sprintf(heartbeatNodeSQL, beat), g.draining, beatArg, kinds, runners, g.id)
	switch {
	case err != nil:
		if ctx.Err() == nil {
			g.logger.WarnContext(ctx, "flywheel: node registry heartbeat failed", "node_id", g.id, "error", err)
		}
	case updated == 0:
		g.insert(ctx, now)
	}
}

// answerDrain reads whether a drain has been requested and, if so, stops every
// runner: each finishes what it has in flight and claims nothing more, and since
// a stopped Runner cannot restart, the node takes work again only after a
// restart. The node refuses AddRunner from then on. The caller holds mu.
//
// A node whose row is gone has no request to answer: the heartbeat's update
// re-inserts the row.
func (g *registration) answerDrain(ctx context.Context) {
	var requested *time.Time
	err := g.db.QueryRow(ctx, drainRequestedSQL, g.id).Scan(&requested)
	switch {
	case errors.Is(err, sql.ErrNoRows):
		return
	case err != nil:
		if ctx.Err() == nil {
			g.logger.WarnContext(ctx, "flywheel: node registry heartbeat failed", "node_id", g.id, "error", err)
		}
		return
	case requested == nil:
		return
	}
	g.drain()
	g.draining = true
	g.logger.InfoContext(ctx, "flywheel: node draining: a drain was requested; its runners claim nothing more",
		"node_id", g.id)
}

// prune deletes the rows of nodes whose heartbeat is older than the retention,
// in id-ordered batches of at most nodePruneBatch, until a batch comes up short
// or ctx ends. The retention counts back from the database's now on PostgreSQL,
// read once, unless the context carries a clock. A node that runs no Scheduler
// prunes nothing, and one whose Scheduler stands by prunes nothing yet: only the
// leader prunes, so a fleet runs one prune, not one per node. Its deletes are by
// predicate, so a prune that overlaps a takeover repeats no harm. A failure is
// logged, and the prune runs again an hour later. The caller holds mu.
func (g *registration) prune(ctx context.Context) {
	if g.retention <= 0 {
		return
	}
	ctx, release, leads := core.LeaderScope(ctx, g.leader)
	defer release()
	if !leads {
		return
	}
	g.lastPrune = time.Now()
	now, err := core.DatabaseNow(ctx, g.db)
	if err != nil {
		if ctx.Err() == nil {
			g.logger.WarnContext(ctx, "flywheel: node registry prune failed", "node_id", g.id, "error", err)
		}
		return
	}
	cutoff := now.UTC().Add(-g.retention)
	stmt := fmt.Sprintf(pruneNodesSQL, nodePruneBatch)
	for ctx.Err() == nil {
		deleted, err := g.db.Exec(ctx, stmt, cutoff, g.id)
		if err != nil {
			if ctx.Err() == nil {
				g.logger.WarnContext(ctx, "flywheel: node registry prune failed", "node_id", g.id, "error", err)
			}
			return
		}
		if deleted < nodePruneBatch {
			return
		}
	}
}

// stop begins to stamp the node's stop time, with its runners' last in-flight counts, and
// returns what waits for that. The write is given up when ctx ends, or after writeTimeout.
// So is the wait, also for a write that doesn't come back then, as one on a SQLite file that
// another program holds. A failure is logged. No write follows it.
func (g *registration) stop(ctx context.Context) (wait func()) {
	ctx, cancel := context.WithTimeout(ctx, writeTimeout)
	written := make(chan error, 1)
	go func() { written <- g.writeStop(ctx) }()
	return func() {
		defer cancel()
		var err error
		select {
		case err = <-written:
		case <-ctx.Done():
			select {
			case err = <-written:
			default:
				err = ctx.Err()
			}
		}
		if err != nil {
			g.logger.WarnContext(ctx, "flywheel: node registry stop failed", "node_id", g.id, "error", err)
		}
	}
}

// writeStop writes the stop time once no other write is under way.
func (g *registration) writeStop(ctx context.Context) error {
	now := core.ProcessNow(ctx).UTC()
	g.mu.Lock()
	defer g.mu.Unlock()
	g.stopped = true
	runners, kinds := g.rowRunners()
	beat, beatArg := core.NowSQL(ctx, g.db, "$2", now)
	stopped, stoppedArg := core.NowSQL(ctx, g.db, "$5", now)
	_, err := g.db.Exec(ctx, fmt.Sprintf(stopNodeSQL, beat, stopped), g.draining, beatArg, kinds, runners,
		stoppedArg, g.id)
	return err
}

// rowRunners reports the node's runners as its row records them, in the order
// they joined the node: each one's name, queues, executor class, slot count,
// and the jobs it has in flight now. It also reports the sorted union of the
// kinds their registries register.
func (g *registration) rowRunners() (runners, kinds string) {
	hosted := g.runners()
	out := make([]core.NodeRunner, len(hosted))
	names := []string{}
	for i, hr := range hosted {
		out[i] = core.NodeRunner{
			Name: hr.cfg.Name, Queues: hr.cfg.Queues, ExecutorClass: hr.cfg.ExecutorClass,
			Concurrency: max(hr.cfg.Concurrency, 1), InFlight: hr.runner.InFlight(),
		}
		for _, k := range hr.kinds {
			if !slices.Contains(names, k) {
				names = append(names, k)
			}
		}
	}
	slices.Sort(names)
	return encodeJSON(out), encodeJSON(names)
}

// encodeJSON encodes v for a jsonb column, as an empty array should it fail.
func encodeJSON(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return "[]"
	}
	return string(raw)
}
