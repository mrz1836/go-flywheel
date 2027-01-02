//go:build loadtest && unix

package loadtest

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/pgxexec"
)

// soakKind is the job kind every soak job carries.
const soakKind = "loadtest.soak"

// soakArgs is a soak job's payload: what its worker does, for how long, and
// where it sits in a fan-out.
type soakArgs struct {
	// B is the behavior.
	B string `json:"b"`
	// W is the simulated work, in milliseconds.
	W int64 `json:"w"`
	// P is the parent's id, on a child or a continuation.
	P string `json:"p,omitempty"`
	// I is the child index: 0 to 2 on a child, continuationIndex on a
	// continuation, noChildIndex otherwise.
	I int `json:"i"`
	// K is the job's key under the soak's limit, empty on a run without one.
	K string `json:"k,omitempty"`
	// Pad widens the row toward a realistic payload: row width drives page count,
	// and page count is what the bloat figures measure.
	Pad string `json:"pad,omitempty"`
}

// Kind names the job kind.
func (soakArgs) Kind() string { return soakKind }

// limit is the limit that a job with these args is under.
func (a soakArgs) limit() flywheel.LimitKey {
	if a.K == "" {
		return flywheel.LimitKey{}
	}
	return flywheel.LimitKey{Name: soakKind, Key: a.K}
}

// fastWorkMillis is the work of a child, a continuation and a periodic fire.
const fastWorkMillis = 100

// soakRetryDelay is the retry backoff of every soak job: short, so a flaky job's
// retry and a doomed job's three attempts finish inside one quiet gap rather than
// climbing the runtime's ladder for minutes.
const soakRetryDelay = time.Second

// soakSnooze is how long a snooze-once job snoozes.
const soakSnooze = time.Second

// errSoakTransient is the failure a flaky, doomed or effect job returns. Left
// unclassified, the runtime retries it.
var errSoakTransient = errors.New("loadtest: simulated transient failure")

// soakWorker runs every soak job, recording each attempt's start and end in the
// ledger around the work.
type soakWorker struct {
	ledger  *ledgerWriter
	effects *effectsClient
}

// Kind names the job kind this worker serves.
func (soakWorker) Kind() string { return soakKind }

// NextRetry overrides the runtime's backoff with a short fixed delay.
func (soakWorker) NextRetry(error, int) time.Duration { return soakRetryDelay }

// Work records the attempt's start, does the job's behavior, and records its
// end before returning.
//
// started_at is taken before the start row is written, so it is a lower bound on
// when the work began, and still after the claim that made this attempt
// possible. The two ledger writes run on a context that cannot be cancelled: a
// stop that cancelled them would leave an attempt the overlap check cannot see.
func (w soakWorker) Work(ctx context.Context, job *flywheel.Job[soakArgs]) (flywheel.Result, error) {
	ledgerCtx := context.WithoutCancel(ctx)
	w.ledger.begin(ledgerCtx, soakAttempt{
		RunID: job.RunID, JobID: job.ID, Behavior: job.Args.B, Parent: job.Args.P, ChildIndex: job.Args.I,
		LimitKey: job.Args.K, StartedAt: time.Now(),
	}, job.Attempt)

	res, key, err := w.do(ctx, job)

	outcome := "ok"
	switch {
	case err != nil:
		outcome = "error"
	case res.Snooze != nil:
		outcome = "snooze"
	}
	w.ledger.finish(ledgerCtx, job.RunID, time.Now(), outcome, key)
	return res, err
}

// do runs the behavior and returns the effect key it sent, if any.
func (w soakWorker) do(ctx context.Context, job *flywheel.Job[soakArgs]) (flywheel.Result, string, error) {
	a := job.Args
	if err := sleepCtx(ctx, time.Duration(a.W)*time.Millisecond); err != nil {
		return flywheel.Result{}, "", err
	}
	first := job.Attempt == 1
	switch a.B {
	case behaviorFlaky:
		if first {
			return flywheel.Result{}, "", errSoakTransient
		}
	case behaviorDoomed:
		return flywheel.Result{}, "", errSoakTransient
	case behaviorSnoozeOnce:
		if first {
			d := soakSnooze
			return flywheel.Result{Snooze: &d}, "", nil
		}
	case behaviorEffect:
		key := job.EffectKey("effect")
		if err := w.effects.call(context.WithoutCancel(ctx), job.ID, key); err != nil {
			return flywheel.Result{}, key, err
		}
		// Fail after the call on the first attempt, so the retry calls again with
		// the same key: the repeat the endpoint must recognize.
		if first {
			return flywheel.Result{}, key, errSoakTransient
		}
		return flywheel.Result{}, key, nil
	case behaviorFanOut, behaviorGroup:
		return soakFollowUps(job), "", nil
	}
	return flywheel.Result{}, "", nil
}

// soakFollowUps returns a parent's three children, and a group parent's
// continuation, all with the parent's key.
func soakFollowUps(job *flywheel.Job[soakArgs]) flywheel.Result {
	children := make([]flywheel.FollowUp, soakChildren)
	for i := range children {
		children[i] = flywheel.FollowUp{
			Kind:   soakKind,
			Args:   soakArgs{B: behaviorChild, W: fastWorkMillis, P: job.ID, I: i, K: job.Args.K},
			Queue:  job.Queue,
			Parent: true,
			Limit:  job.Args.limit(),
		}
	}
	res := flywheel.Result{FollowUps: children}
	if job.Args.B == behaviorGroup {
		res.OnChildrenEnd = []flywheel.Continuation{{
			On:    flywheel.EndAny,
			Kind:  soakKind,
			Args:  soakArgs{B: behaviorContinuation, W: fastWorkMillis, P: job.ID, I: continuationIndex, K: job.Args.K},
			Queue: job.Queue,
			Limit: job.Args.limit(),
		}}
	}
	return res
}

// sleepCtx waits d, or until ctx ends.
func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return nil
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		return fmt.Errorf("loadtest: work interrupted: %w", ctx.Err())
	}
}

// soakBehaviors is the mix the producers draw from, with weights out of 100.
//
//nolint:gochecknoglobals // a fixed, read-only table
var soakBehaviors = []struct {
	name   string
	weight int
}{
	{behaviorFast, 40},
	{behaviorSlow, 10},
	{behaviorFlaky, 10},
	{behaviorDoomed, 5},
	{behaviorSnoozeOnce, 10},
	{behaviorEffect, 10},
	{behaviorFanOut, 8},
	{behaviorGroup, 7},
}

// The enqueue paths the producers use.
const (
	sourceInsert = "insert"
	sourceBatch  = "batch"
	sourceTx     = "tx"
)

// soakPadding is the filler that widens each job's row.
//
//nolint:gochecknoglobals // a fixed, read-only filler
var soakPadding = strings.Repeat("soak-payload-", 8)

// soakProducer is the closed loop that keeps Config.Jobs jobs active, through
// three enqueue paths: one job through database/sql, a batch on a pgx pool, and
// a pgx transaction that writes a domain row beside its jobs.
type soakProducer struct {
	cfg    Config
	rng    *rand.Rand
	client *flywheel.Client
	pool   *pgxpool.Pool
	ledger string
	lease  time.Duration

	// track hands a landed job to the checker, with an instant at which it was
	// known not to have finished: before its insert began.
	track func(id, behavior string, at time.Time)
	// rolledBack records the jobs of a transaction that did not commit.
	rolledBack func(ids []string)
	// countActive reports how many jobs are active.
	countActive func(ctx context.Context) (int64, error)

	txAlternate bool

	enqueued   atomic.Int64
	bySource   map[string]*atomic.Int64
	byBehavior map[string]*atomic.Int64
	errs       atomic.Int64
	tx         struct{ committed, rolledBack, failed, ambiguous, inconsistent atomic.Int64 }
	lastErr    atomic.Value
}

// newSoakProducer builds the producer.
func newSoakProducer(cfg Config, client *flywheel.Client, pool *pgxpool.Pool, ledger string) *soakProducer {
	p := &soakProducer{
		cfg: cfg, client: client, pool: pool, ledger: ledger, lease: leaseFor(cfg),
		rng:        rand.New(rand.NewPCG(uint64(cfg.Seed), 0x50a4)), //nolint:gosec // a reproducible workload, not a secret
		bySource:   map[string]*atomic.Int64{},
		byBehavior: map[string]*atomic.Int64{},
	}
	for _, s := range []string{sourceInsert, sourceBatch, sourceTx} {
		p.bySource[s] = &atomic.Int64{}
	}
	for _, b := range soakBehaviors {
		p.byBehavior[b.name] = &atomic.Int64{}
	}
	return p
}

// producerInterval is the closed loop's cadence.
const producerInterval = 500 * time.Millisecond

// run tops the active population up every producerInterval until ctx ends.
func (p *soakProducer) run(ctx context.Context) {
	ticker := time.NewTicker(producerInterval)
	defer ticker.Stop()
	for {
		if err := p.topUp(ctx); err != nil && ctx.Err() == nil {
			p.fail(err)
		}
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}

// fail counts a producer error and keeps the latest for the report.
func (p *soakProducer) fail(err error) {
	p.errs.Add(1)
	p.lastErr.Store(err.Error())
}

// failUnlessStopped counts err unless ctx has ended: an enqueue cut short by
// the end of the run is not a failure of the system under test.
func (p *soakProducer) failUnlessStopped(ctx context.Context, err error) {
	if ctx.Err() == nil {
		p.fail(err)
	}
}

// soakJob is one job a top-up is about to enqueue.
type soakJob struct {
	behavior string
	args     []byte
	opts     flywheel.InsertOpts
}

// topUp enqueues enough jobs to bring the active population back to Jobs.
func (p *soakProducer) topUp(ctx context.Context) error {
	active, err := p.countActive(ctx)
	if err != nil {
		return err
	}
	deficit := int64(p.cfg.Jobs) - active
	if deficit <= 0 {
		return nil
	}
	var inserts, batch, tx []soakJob
	for range deficit {
		job, err := p.next()
		if err != nil {
			return err
		}
		switch u := p.rng.IntN(100); {
		case u < 30:
			inserts = append(inserts, job)
		case u < 70:
			batch = append(batch, job)
		default:
			tx = append(tx, job)
		}
	}
	for _, j := range inserts {
		if ctx.Err() != nil {
			return nil
		}
		p.insertOne(ctx, j)
	}
	if len(batch) > 0 && ctx.Err() == nil {
		p.insertBatch(ctx, batch)
	}
	for len(tx) > 0 && ctx.Err() == nil {
		n := min(len(tx), 1+p.rng.IntN(4))
		p.insertTx(ctx, tx[:n])
		tx = tx[n:]
	}
	return nil
}

// next draws one top-level job from the seeded mix.
func (p *soakProducer) next() (soakJob, error) {
	u := p.rng.IntN(100)
	behavior := behaviorFast
	for _, b := range soakBehaviors {
		if u < b.weight {
			behavior = b.name
			break
		}
		u -= b.weight
	}
	work := int64(50 + p.rng.IntN(200))
	if behavior == behaviorSlow {
		// 1.2 to 1.7 leases: only renewal keeps such a job claimed.
		work = int64((1.2 + 0.5*p.rng.Float64()) * float64(p.lease.Milliseconds()))
	}
	a := soakArgs{B: behavior, W: work, I: noChildIndex, Pad: soakPadding}
	if p.cfg.LimitKeys > 0 {
		a.K = fmt.Sprintf("k%d", p.rng.IntN(p.cfg.LimitKeys))
	}
	args, err := json.Marshal(a)
	if err != nil {
		return soakJob{}, fmt.Errorf("loadtest: encode a soak job: %w", err)
	}
	opts := flywheel.InsertOpts{
		Queue: p.cfg.Queue, ExecutorClass: flywheel.ExecutorClass(p.cfg.ExecutorClass), Limit: a.limit(),
	}
	if behavior == behaviorDoomed {
		opts.MaxAttempts = 3
	}
	return soakJob{behavior: behavior, args: args, opts: opts}, nil
}

// landed counts and tracks a job that committed.
func (p *soakProducer) landed(id, behavior, source string, at time.Time) {
	p.enqueued.Add(1)
	p.bySource[source].Add(1)
	p.byBehavior[behavior].Add(1)
	p.track(id, behavior, at)
}

// insertOne enqueues one job on the default path, the client's database/sql
// pool in autocommit.
func (p *soakProducer) insertOne(ctx context.Context, j soakJob) {
	at := time.Now()
	id, err := flywheel.Enqueue(ctx, p.client, soakKind, j.args, j.opts)
	if err != nil {
		p.failUnlessStopped(ctx, err)
		return
	}
	p.landed(id, j.behavior, sourceInsert, at)
}

// insertBatch enqueues a batch through InsertMany on the pgx pool, which writes
// each chunk in a transaction of its own.
func (p *soakProducer) insertBatch(ctx context.Context, jobs []soakJob) {
	items := make([]flywheel.BatchItem, len(jobs))
	for i, j := range jobs {
		items[i] = flywheel.BatchItem{Kind: soakKind, Args: j.args, Opts: j.opts}
	}
	at := time.Now()
	res, err := flywheel.InsertMany(ctx, p.client, items, flywheel.BatchOpts{Exec: pgxexec.Wrap(p.pool)})
	if err != nil {
		p.failUnlessStopped(ctx, err)
	}
	for i, id := range res.IDs {
		if id != "" {
			p.landed(id, jobs[i].behavior, sourceBatch, at)
		}
	}
}

// txRollbackShare is the share of transactional enqueues rolled back on purpose.
const txRollbackShare = 0.10

// insertTx writes a domain row and enqueues its job in one pgx transaction,
// alternating between InsertOpts.Exec and BatchOpts.Exec, and commits or, a
// tenth of the time, rolls back. Then it reads back what landed and judges it
// against how the transaction ended.
func (p *soakProducer) insertTx(ctx context.Context, jobs []soakJob) {
	at := time.Now()
	tx, err := p.pool.Begin(ctx)
	if err != nil {
		p.failUnlessStopped(ctx, err)
		return
	}
	exec := pgxexec.Wrap(tx)
	p.txAlternate = !p.txAlternate

	ids := make([]string, len(jobs))
	err = func() error {
		if p.txAlternate {
			for i, j := range jobs {
				opts := j.opts
				opts.Exec = exec
				id, err := flywheel.Enqueue(ctx, p.client, soakKind, j.args, opts)
				ids[i] = id
				if err != nil {
					return err
				}
			}
		} else {
			items := make([]flywheel.BatchItem, len(jobs))
			for i, j := range jobs {
				items[i] = flywheel.BatchItem{Kind: soakKind, Args: j.args, Opts: j.opts}
			}
			res, err := flywheel.InsertMany(ctx, p.client, items, flywheel.BatchOpts{Exec: exec})
			copy(ids, res.IDs)
			if err != nil {
				return err
			}
		}
		for _, id := range ids {
			if _, err := tx.Exec(ctx, `INSERT INTO `+p.ledger+`.domain_rows (id, job_id) VALUES ($1, $2)`,
				domainID(id), id); err != nil {
				return err
			}
		}
		return nil
	}()

	mode := txCommitted
	switch {
	case err != nil:
		mode = txFailed
		p.failUnlessStopped(ctx, err)
		_ = tx.Rollback(context.WithoutCancel(ctx))
	case p.rng.Float64() < txRollbackShare:
		mode = txRolledBack
		_ = tx.Rollback(context.WithoutCancel(ctx))
	default:
		if cerr := tx.Commit(ctx); cerr != nil {
			mode = txAmbiguous
			p.failUnlessStopped(ctx, cerr)
		}
	}
	var known []string
	var behaviors []string
	for i, id := range ids {
		if id != "" {
			known = append(known, id)
			behaviors = append(behaviors, jobs[i].behavior)
		}
	}
	if len(known) == 0 {
		p.tx.failed.Add(1)
		return
	}
	p.resolveTx(ctx, mode, known, behaviors, at)
}

// domainID names the domain row of a job.
func domainID(jobID string) string { return "domain-" + jobID }

// txResolveTimeout bounds the read-back after a transactional enqueue; a
// failover can make it wait.
const txResolveTimeout = 2 * time.Minute

// resolveTx reads back which of a transaction's domain rows and jobs exist, and
// judges each against how the transaction ended.
func (p *soakProducer) resolveTx(ctx context.Context, mode txMode, ids, behaviors []string, at time.Time) {
	switch mode {
	case txCommitted:
		p.tx.committed.Add(1)
	case txRolledBack:
		p.tx.rolledBack.Add(1)
	case txFailed:
		p.tx.failed.Add(1)
	case txAmbiguous:
		p.tx.ambiguous.Add(1)
	}

	domains := make([]string, len(ids))
	for i, id := range ids {
		domains[i] = domainID(id)
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), txResolveTimeout)
	defer cancel()
	var found [][2]bool
	retryLedger(rctx, discardLogger(), "resolve", func(c context.Context) error {
		rows, err := p.pool.Query(c, `
			SELECT d.id IS NOT NULL, j.id IS NOT NULL
			FROM unnest($1::text[], $2::text[]) WITH ORDINALITY AS x(job_id, domain_id, n)
			LEFT JOIN `+p.ledger+`.domain_rows d ON d.id = x.domain_id
			LEFT JOIN jobs j ON j.id = x.job_id
			ORDER BY x.n`, ids, domains)
		if err != nil {
			return err
		}
		defer rows.Close()
		found = found[:0]
		for rows.Next() {
			var pair [2]bool
			if err := rows.Scan(&pair[0], &pair[1]); err != nil {
				return err
			}
			found = append(found, pair)
		}
		return rows.Err()
	})
	if len(found) != len(ids) {
		// The read never landed: a run that ended mid-outage. Treat the jobs as
		// unknown rather than guess; the follow-up checks still see any that ran.
		p.fail(fmt.Errorf("loadtest: could not read back a transactional enqueue: %w",
			errors.Join(errLedgerUnavailable, rctx.Err())))
		return
	}
	var rolled []string
	for i, pair := range found {
		consistent, landed := judgeTx(txResolution{mode: mode, domain: pair[0], job: pair[1]})
		switch {
		case !consistent:
			p.tx.inconsistent.Add(1)
		case landed:
			p.landed(ids[i], behaviors[i], sourceTx, at)
		default:
			rolled = append(rolled, ids[i])
		}
	}
	if len(rolled) > 0 {
		p.rolledBack(rolled)
	}
}

// workload renders the producer's counts.
func (p *soakProducer) workload() SoakWorkload {
	w := SoakWorkload{
		Enqueued: p.enqueued.Load(), ProducerErrors: p.errs.Load(),
		BySource: map[string]int64{}, ByBehavior: map[string]int64{},
	}
	for k, v := range p.bySource {
		w.BySource[k] = v.Load()
	}
	for k, v := range p.byBehavior {
		w.ByBehavior[k] = v.Load()
	}
	return w
}

// transactions renders the transactional enqueues' counts.
func (p *soakProducer) transactions() SoakTransactions {
	return SoakTransactions{
		Committed: p.tx.committed.Load(), RolledBack: p.tx.rolledBack.Load(), Failed: p.tx.failed.Load(),
		Ambiguous: p.tx.ambiguous.Load(), Inconsistent: p.tx.inconsistent.Load(),
	}
}
