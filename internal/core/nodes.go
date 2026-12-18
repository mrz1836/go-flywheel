package core

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"time"
)

// ErrNodeNotFound is returned by RequestDrain when no node that has not stopped
// has the id.
var ErrNodeNotFound = errors.New("flywheel: node not found")

// defaultNodeStaleAfter is how long a node may go without a heartbeat before
// ListNodes flags it stale, when ListNodesParams.StaleAfter is zero.
const defaultNodeStaleAfter = time.Minute

// defaultNodeListLimit is how many nodes ListNodes returns when
// ListNodesParams.Limit is zero or negative.
const defaultNodeListLimit = 100

// NodeRunner is one runner of a node, as the node last reported it.
type NodeRunner struct {
	// Name is the runner's RunnerConfig.Name; empty when unset.
	Name string `json:"name,omitempty"`
	// Queues are the queues the runner claims from.
	Queues []string `json:"queues"`
	// ExecutorClass is the routing label the runner serves.
	ExecutorClass ExecutorClass `json:"executor_class"`
	// Concurrency is the runner's slot count.
	Concurrency int `json:"concurrency"`
	// InFlight is how many of its slots were running a job at the node's last
	// heartbeat.
	InFlight int `json:"in_flight"`
}

// NodeInfo is one process lifetime of a Node that registers itself
// (NodeConfig.RegistryInterval): what it runs, and how recently it said so.
//
// A run belongs to the node whose ExecutorID equals the run's executor_id
// (JobRunView.ExecutorID) and whose span — [StartedAt, StoppedAt], or
// [StartedAt, HeartbeatAt] while it has not stopped — covers the run's
// started_at. Both halves are needed: a host and process id repeat across
// restarts, so an ExecutorID alone can match several nodes. The rule holds for
// one registering Node per process, since two in one process share an
// executor identity and overlap in time.
//
// A node that dies without stopping writes no StoppedAt: it reads Stale from
// StaleAfter after its last heartbeat until node retention
// (SchedulerConfig.NodeRetention) prunes its row.
type NodeInfo struct {
	// ID is minted when the node starts: one per process lifetime.
	ID string `json:"id"`
	// ExecutorID is the node's host:pid, the job_runs.executor_id of its runs.
	ExecutorID string `json:"executor_id"`
	// Host is the node's hostname.
	Host string `json:"host"`
	// Version and Commit are what the host set in NodeConfig, empty when unset.
	Version string `json:"version,omitempty"`
	Commit  string `json:"commit,omitempty"`
	// StartedAt is when the node started; HeartbeatAt when it last checked in.
	// Both are UTC.
	StartedAt   time.Time `json:"started_at"`
	HeartbeatAt time.Time `json:"heartbeat_at"`
	// StoppedAt is when the node's Run returned, in UTC; nil while it runs, and
	// for a node that died without stopping.
	StoppedAt *time.Time `json:"stopped_at,omitempty"`
	// Stale reports a node that has not stopped and whose heartbeat is older
	// than ListNodesParams.StaleAfter, by the clock ListNodes reads: the
	// database's on PostgreSQL, which stamped the heartbeat, unless the context
	// carries a clock.
	Stale bool `json:"stale"`
	// Scheduler reports that the node runs a Scheduler.
	Scheduler bool `json:"scheduler"`
	// Leader reports that the node's Scheduler holds the scheduler's lease, live
	// by the clock ListNodes reads: it runs the periodic tick and the
	// maintenance while every other node's Scheduler stands by
	// (SchedulerConfig.Election). At most one node leads. A Scheduler outside a
	// registering Node leads under an id of its own, which marks no node:
	// SchedulerLeader reads the lease whoever holds it.
	Leader bool `json:"leader"`
	// Draining reports that the node saw a drain request and stopped its
	// runners' claims; Drained, that it is draining with nothing in flight.
	Draining bool `json:"draining"`
	Drained  bool `json:"drained"`
	// DrainRequestedAt is when RequestDrain asked the node to drain, in UTC.
	DrainRequestedAt *time.Time `json:"drain_requested_at,omitempty"`
	// Runners are the node's runners, as of its last heartbeat, or of the last
	// Node.AddRunner or Node.RemoveRunner since, which write the row at once.
	Runners []NodeRunner `json:"runners"`
	// Kinds is every kind its runners' registries register, sorted.
	Kinds []string `json:"kinds"`
}

// ListNodesParams bounds a ListNodes call. Its zero value lists up to 100
// nodes that have not stopped, flagging those silent for over a minute as
// stale.
type ListNodesParams struct {
	// StoppedSince also lists the nodes that stopped at or after it. Zero lists
	// only the nodes that have not stopped.
	StoppedSince time.Time
	// StaleAfter is how long a node may go without a heartbeat before it reads
	// Stale. Zero (or negative) selects one minute; keep it well above the
	// nodes' RegistryInterval, or a healthy node reads stale between beats.
	StaleAfter time.Duration
	// Limit caps how many nodes are returned. Zero (or negative) selects 100;
	// above MaxReadLimit reads MaxReadLimit.
	Limit int
}

// ListNodes returns the registered nodes that have not stopped, then, with a
// non-zero StoppedSince, those that stopped at or after it; each group newest
// start first (then by id), at most Limit. A node is Stale when it has not
// stopped and its heartbeat is older than StaleAfter: by the clock the context
// carries (clock.WithClock), else by the database's now() on PostgreSQL, read
// once, and the process's on SQLite. A node is Leader when its id holds the
// scheduler's lease, unexpired by the same clock.
//
// It reads job_nodes, which holds one row per registering process lifetime
// within node retention, with the lease's holder from job_leaders in the same
// statement; the stale and leader flags are computed from the rows it returns.
// A node pruned by retention is gone, so StoppedSince reaches no further back
// than SchedulerConfig.NodeRetention.
func ListNodes(ctx context.Context, db Executor, p ListNodesParams) ([]NodeInfo, error) {
	if db == nil {
		return nil, fmt.Errorf("flywheel: ListNodes: db is nil")
	}
	limit := p.Limit
	switch {
	case limit <= 0:
		limit = defaultNodeListLimit
	case limit > MaxReadLimit:
		limit = MaxReadLimit
	}
	staleAfter := p.StaleAfter
	if staleAfter <= 0 {
		staleAfter = defaultNodeStaleAfter
	}
	ex := withSQLiteTimes(db)
	// Staleness is judged against the database's now on PostgreSQL, read once,
	// unless the context carries a clock: a reader on a host whose clock is off
	// then reports what every other reader does.
	now, err := clockOf(ctx, ex).read(ctx, ex)
	if err != nil {
		return nil, fmt.Errorf("flywheel: ListNodes: %w", err)
	}

	// The leader's holder is one scalar subquery, the same for every row: it is
	// compared with each node's id here, in Go, so a host whose node ids are uuid
	// never compares a uuid with the holder's text in SQL.
	var a sqlArgs
	query := "SELECT " + jobNodeColumns + ", (" + leaderHolderSQL(&a, now.UTC()) + ") " +
		"FROM job_nodes WHERE stopped_at IS NULL"
	if !p.StoppedSince.IsZero() {
		query += " OR stopped_at >= " + a.bind(p.StoppedSince.UTC())
	}
	query += " ORDER BY CASE WHEN stopped_at IS NULL THEN 0 ELSE 1 END, started_at DESC, id DESC " +
		limitSQL(&a, dialectOf(ex), limit)
	var leader *string
	rows, err := scanNodeRows(ctx, ex, query, a.vals, func(r *jobNodeRow) []any {
		return append(jobNodeDest(r), &leader)
	})
	if err != nil {
		return nil, fmt.Errorf("flywheel: ListNodes: %w", err)
	}

	out := make([]NodeInfo, len(rows))
	for i, row := range rows {
		info, err := nodeInfoFromRow(row)
		if err != nil {
			return nil, fmt.Errorf("flywheel: ListNodes: node %q: %w", row.ID, err)
		}
		info.Stale = info.StoppedAt == nil && now.Sub(info.HeartbeatAt) > staleAfter
		info.Leader = leader != nil && *leader == info.ID
		out[i] = info
	}
	return out, nil
}

// leaderHolderSQL is the statement that reads the holder of the scheduler's
// lease when it is live at now, binding its values on a: a scalar subquery,
// NULL when the lease has run out or was never taken.
func leaderHolderSQL(a *sqlArgs, now time.Time) string {
	return "SELECT holder FROM job_leaders WHERE name = " + a.bind(schedulerElection) +
		" AND expires_at > " + a.bind(now)
}

// jobNodeColumns are every column of job_nodes, in the order jobNodeDest scans
// them.
const jobNodeColumns = "id, executor_id, host, version, commit_hash, started_at, heartbeat_at, stopped_at, " +
	"scheduler, draining, drain_requested_at, runners, kinds"

// jobNodeDest returns where a row selected as jobNodeColumns scans to: r's
// fields, in the list's order. The id scans into a string, so a uuid id reads as
// its text, and the runners and kinds as the bytes stored.
func jobNodeDest(r *jobNodeRow) []any {
	return []any{
		&r.ID, &r.ExecutorID, &r.Host, &r.Version, &r.CommitHash, &r.StartedAt, &r.HeartbeatAt, &r.StoppedAt,
		&r.Scheduler, &r.Draining, &r.DrainRequestedAt, (*[]byte)(&r.Runners), (*[]byte)(&r.Kinds),
	}
}

// scanNodeRows runs query on ex and scans every row it reads into a jobNodeRow
// through the destinations dest returns for it, built once for the read:
// jobNodeDest for a statement selecting jobNodeColumns, nodeStartDest for one
// selecting nodeStartColumns.
func scanNodeRows(
	ctx context.Context, ex Executor, query string, args []any, dest func(*jobNodeRow) []any,
) ([]jobNodeRow, error) {
	rows, err := ex.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer func() { _ = rows.Close() }()
	var (
		out []jobNodeRow
		row jobNodeRow
	)
	to := dest(&row)
	for rows.Next() {
		if err := rows.Scan(to...); err != nil {
			return nil, err
		}
		out = append(out, row)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	return out, rows.Close()
}

// nodeInfoFromRow maps a job_nodes row to its NodeInfo, decoding its runners
// and kinds and deriving Drained; Stale is the caller's, since it needs a clock.
func nodeInfoFromRow(row jobNodeRow) (NodeInfo, error) {
	info := NodeInfo{
		ID: row.ID, ExecutorID: row.ExecutorID, Host: row.Host, Version: row.Version, Commit: row.CommitHash,
		StartedAt: row.StartedAt.UTC(), HeartbeatAt: row.HeartbeatAt.UTC(), StoppedAt: utcPtr(row.StoppedAt),
		Scheduler: row.Scheduler, Draining: row.Draining, DrainRequestedAt: utcPtr(row.DrainRequestedAt),
		Runners: []NodeRunner{}, Kinds: []string{},
	}
	if len(row.Runners) > 0 {
		if err := json.Unmarshal(row.Runners, &info.Runners); err != nil {
			return NodeInfo{}, fmt.Errorf("decode runners: %w", err)
		}
	}
	if len(row.Kinds) > 0 {
		if err := json.Unmarshal(row.Kinds, &info.Kinds); err != nil {
			return NodeInfo{}, fmt.Errorf("decode kinds: %w", err)
		}
	}
	if info.Draining {
		info.Drained = true
		for _, r := range info.Runners {
			if r.InFlight > 0 {
				info.Drained = false
				break
			}
		}
	}
	return info, nil
}

// utcPtr returns t in UTC, or nil for a nil t.
func utcPtr(t *time.Time) *time.Time {
	if t == nil {
		return nil
	}
	u := t.UTC()
	return &u
}

// RequestDrain asks a registered node to stop taking work: within one
// heartbeat (NodeConfig.RegistryInterval) the node stops every runner's claims
// and reports Draining, then Drained once nothing is in flight. It keeps
// running — its health server and its Scheduler — until its context ends, and
// since a stopped Runner cannot restart, it takes work again only after a
// restart.
//
// It stamps the node's drain_requested_at and writes one AuditDrainRequested
// entry for the node (AuditTargetNode) to the control history, attributed to the
// context's actor (WithActor; the system when there is none), in one
// transaction — a savepoint when db is a caller's transaction — that also runs
// the context's audit hook. A drain already requested changes nothing and
// records nothing. A node that has stopped, or an id no node has, is
// ErrNodeNotFound.
//
// An empty id is refused with a *ValidationError naming "node_id", and an actor
// the history can't record with a *ValidationError naming its field, each
// before anything is written.
func RequestDrain(ctx context.Context, db Executor, nodeID string) error {
	if db == nil {
		return fmt.Errorf("flywheel: RequestDrain: db is nil")
	}
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	if nodeID == "" {
		return newValidationError("node_id", "is required")
	}
	err = inTx(ctx, db, func(ex Executor) error {
		now := clockAt(ctx, ex, processNow(ctx).UTC())
		var a sqlArgs
		changed, err := ex.Exec(ctx, fmt.Sprintf(requestDrainSQL, a.now(now), a.bind(nodeID)), a.vals...)
		if err != nil {
			return err
		}
		if changed == 1 {
			return recordAudit(ctx, ex, actor, now,
				[]auditChange{{target: AuditTargetNode, targetID: nodeID, action: AuditDrainRequested}})
		}
		// Nothing changed: a drain already requested, or no node to drain.
		var (
			id        string
			stoppedAt *time.Time
		)
		switch err := ex.QueryRow(ctx, drainedNodeSQL, nodeID).Scan(&id, &stoppedAt); {
		case errors.Is(err, sql.ErrNoRows):
			return ErrNodeNotFound
		case err != nil:
			return err
		}
		if stoppedAt != nil {
			return ErrNodeNotFound
		}
		return nil
	})
	if err != nil && !errors.Is(err, ErrNodeNotFound) {
		return fmt.Errorf("flywheel: request drain of node %q: %w", nodeID, err)
	}
	return err
}

// The statements of a drain request. job_nodes has no soft delete.
const (
	// requestDrainSQL stamps a running node's drain request, unless it has one.
	requestDrainSQL = `UPDATE job_nodes SET drain_requested_at = %s ` +
		`WHERE id = %s AND stopped_at IS NULL AND drain_requested_at IS NULL`
	// drainedNodeSQL reads whether a node a drain request changed nothing on
	// has stopped.
	drainedNodeSQL = `SELECT id, stopped_at FROM job_nodes WHERE id = $1 LIMIT 1`
)
