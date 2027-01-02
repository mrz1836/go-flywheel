package opsapi

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/mrz1836/go-flywheel/flywheeltest"
	"github.com/mrz1836/go-flywheel/internal/stmthook"
	"github.com/mrz1836/go-flywheel/internal/testkit"
	"github.com/stretchr/testify/require"
)

// invoiceArgs is a job the write tests discard: its worker always fails for
// good.
type invoiceArgs struct {
	N int `json:"n"`
}

// Kind implements flywheel.Args.
func (invoiceArgs) Kind() string { return "invoice.render" }

// invoiceWorker fails every invoice permanently.
type invoiceWorker struct{}

// Kind implements flywheel.Worker.
func (invoiceWorker) Kind() string { return invoiceArgs{}.Kind() }

// Work fails the job for good, so it is discarded.
func (invoiceWorker) Work(context.Context, *flywheel.Job[invoiceArgs]) (flywheel.Result, error) {
	return flywheel.Result{}, flywheel.Permanent(errors.New("the invoice template is missing"))
}

// world is a database the write tests act on, with the means to put a job in
// each state through the root package.
type world struct {
	t      *testing.T
	db     flywheel.Executor
	driver flywheel.Driver
	client *flywheel.Client
	// seq names each queue a helper makes, so no two fixtures share one.
	seq atomic.Int64
}

// newWorld is a world over db, whose runners use the driver newDriver makes.
func newWorld(t *testing.T, db flywheel.Executor, newDriver func(testing.TB, flywheel.Executor) flywheel.Driver) *world {
	t.Helper()
	return &world{t: t, db: db, driver: newDriver(t, db), client: flywheel.NewClient(db)}
}

// mustSQLiteDriver returns a SQLite Driver over db, failing the test when its
// connection is refused.
func mustSQLiteDriver(t testing.TB, db flywheel.Executor) flywheel.Driver {
	t.Helper()
	d, err := flywheel.NewSQLiteDriver(db)
	require.NoError(t, err)
	return d
}

// newSQLiteWorld is a world on a fresh SQLite database.
func newSQLiteWorld(t *testing.T) *world {
	t.Helper()
	return newWorld(t, flywheeltest.NewDB(t), mustSQLiteDriver)
}

// queue returns a queue name no other fixture uses.
func (w *world) queue(prefix string) string {
	return fmt.Sprintf("%s-%d", prefix, w.seq.Add(1))
}

// insert enqueues an email job with opts and returns its id: available, unless
// opts schedule it later.
func (w *world) insert(opts flywheel.InsertOpts) string {
	w.t.Helper()
	if opts.Queue == "" {
		opts.Queue = "emails"
	}
	id, err := flywheel.Insert(context.Background(), w.client, emailArgs{To: "a@example.com"}, opts)
	require.NoError(w.t, err)
	return id
}

// discarded enqueues n invoice jobs with opts and runs them, so each is
// discarded, and returns their ids.
func (w *world) discarded(n int, opts flywheel.InsertOpts) []string {
	w.t.Helper()
	if opts.Queue == "" {
		opts.Queue = w.queue("invoices")
	}
	ctx := context.Background()
	ids := make([]string, n)
	for i := range ids {
		id, err := flywheel.Insert(ctx, w.client, invoiceArgs{N: i}, opts)
		require.NoError(w.t, err)
		ids[i] = id
	}
	reg := flywheel.NewRegistry()
	flywheel.Register[invoiceArgs](reg, invoiceWorker{})
	runner, err := flywheel.NewRunner(flywheel.RunnerConfig{
		DB: w.db, Driver: w.driver, Registry: reg, Queues: []string{opts.Queue}, Concurrency: 1, ClaimAnyClass: true,
		PollInterval: 10 * time.Millisecond,
	})
	require.NoError(w.t, err)
	// Run, not RunUntilIdle, which waits for every job in the database to
	// finish: the runner stops once these are discarded, whatever else waits.
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- runner.Run(runCtx) }()
	for _, id := range ids {
		flywheeltest.WaitForJobState(w.t, w.db, id, flywheel.StateDiscarded, 10*time.Second)
	}
	stop()
	require.ErrorIs(w.t, <-done, context.Canceled)
	return ids
}

// running enqueues an email job and claims it, so it is running under a lease,
// and returns its id.
func (w *world) running() string {
	w.t.Helper()
	queue := w.queue("held")
	id := w.insert(flywheel.InsertOpts{Queue: queue})
	claimed, err := w.driver.Dequeue(context.Background(), []string{queue}, "", true, 1, time.Hour)
	require.NoError(w.t, err)
	require.Len(w.t, claimed, 1)
	require.Equal(w.t, id, claimed[0].ID)
	return id
}

// parent enqueues a report job with n email children, and returns their ids.
func (w *world) parent(n int) (string, []string) {
	w.t.Helper()
	parent := w.insert(flywheel.InsertOpts{Queue: w.queue("reports")})
	children := make([]string, n)
	for i := range children {
		children[i] = w.insert(flywheel.InsertOpts{Queue: w.queue("emails"), Parent: &parent})
	}
	return parent, children
}

// schedule installs an active schedule whose next fire is missed, and returns
// its slug.
func (w *world) schedule() string {
	w.t.Helper()
	slug := w.queue("digest")
	testkit.InstallPeriodic(w.t, w.db, slug, emailArgs{}.Kind(), time.Now().Add(-10*time.Minute))
	return slug
}

// limit declares a rule for a limit of the test's own, of at most four jobs at once, and returns its
// name.
func (w *world) limit() string {
	w.t.Helper()
	name := w.queue("smtp")
	require.NoError(w.t, flywheel.DeclareLimits(context.Background(), w.db, map[string]flywheel.LimitRule{name: {MaxConcurrent: 4}}))
	return name
}

// limitRow is a limit, or with a Key the rule of that key alone.
type limitRow struct {
	flywheel.LimitKey
	Rule      flywheel.LimitRule
	Source    flywheel.LimitSource
	Unlimited bool
}

// limits returns what flywheel.ListLimits has for the limit name, and behind it its keys that have a
// rule of their own; all limits for an empty name.
func (w *world) limits(name string) []limitRow {
	w.t.Helper()
	all, err := flywheel.ListLimits(context.Background(), w.db)
	require.NoError(w.t, err)
	var rows []limitRow
	for _, l := range all {
		if name != "" && l.Name != name {
			continue
		}
		rows = append(rows, limitRow{flywheel.LimitKey{Name: l.Name}, l.Rule, l.Source, l.Unlimited})
		keys, err := flywheel.ListLimitKeys(context.Background(), w.db, flywheel.LimitKeysParams{Name: l.Name, Overridden: true, Limit: flywheel.MaxReadLimit})
		require.NoError(w.t, err)
		for _, k := range keys.Items {
			rows = append(rows, limitRow{flywheel.LimitKey{Name: l.Name, Key: k.Key}, k.Rule, k.Source, k.Unlimited})
		}
	}
	return rows
}

// node runs a registering node until the test ends, and returns its id once
// it is registered.
func (w *world) node() string {
	w.t.Helper()
	reg := flywheel.NewRegistry()
	flywheel.Register(reg, &flywheeltest.SuccessWorker{})
	n, err := flywheel.NewNode(flywheel.NodeConfig{
		Runners: []flywheel.RunnerConfig{{
			DB: w.db, Driver: w.driver, Registry: reg, Queues: []string{w.queue("idle")}, ClaimAnyClass: true,
			PollInterval: time.Hour,
		}},
		RegistryInterval: time.Hour,
	})
	require.NoError(w.t, err)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		_ = n.Run(ctx)
	}()
	w.t.Cleanup(func() {
		cancel()
		select {
		case <-done:
		case <-time.After(10 * time.Second):
		}
	})
	var id string
	require.Eventually(w.t, func() bool {
		nodes, listErr := flywheel.ListNodes(context.Background(), w.db, flywheel.ListNodesParams{})
		if listErr != nil || len(nodes) == 0 {
			return false
		}
		for _, info := range nodes {
			if info.StoppedAt == nil {
				id = info.ID
				return true
			}
		}
		return false
	}, 10*time.Second, 10*time.Millisecond, "the node registers")
	return id
}

// job reads id as the root package does.
func (w *world) job(id string) flywheel.JobView {
	w.t.Helper()
	view, err := flywheel.FindJob(context.Background(), w.db, id)
	require.NoError(w.t, err)
	return view
}

// state is id's state, or "" when no job has it.
func (w *world) state(id string) flywheel.JobState {
	w.t.Helper()
	return flywheeltest.StateOf(w.t, w.db, id)
}

// audits counts the control history's entries.
func (w *world) audits() int {
	w.t.Helper()
	return auditCount(w.t, w.db)
}

// auditCount counts db's control-history entries.
func auditCount(t testing.TB, db flywheel.Executor) int {
	t.Helper()
	var n int
	require.NoError(t, db.QueryRow(context.Background(), "SELECT count(*) FROM job_audit").Scan(&n))
	return n
}

// lastAudit is the newest entry about the job id.
func (w *world) lastAudit(id string) flywheel.AuditEntry {
	w.t.Helper()
	return w.lastAuditOf(flywheel.AuditTargetJob, id)
}

// lastAuditOf is the newest entry about the target of kind of that name.
func (w *world) lastAuditOf(kind flywheel.AuditTarget, target string) flywheel.AuditEntry {
	w.t.Helper()
	page, err := flywheel.ListAudit(context.Background(), w.db, flywheel.ListAuditParams{TargetType: kind, TargetID: target, Limit: 1})
	require.NoError(w.t, err)
	require.NotEmpty(w.t, page.Entries, "an entry about %s", target)
	return page.Entries[0]
}

// writesOn builds a handler over cfg with every write turned on, a client for
// the trigger, and an Authorize that allows every request as the operator,
// with a reason, when cfg names none.
func writesOn(t testing.TB, cfg Config) http.Handler {
	t.Helper()
	cfg.Writes = true
	cfg.AllowRunningRetry = true
	if cfg.Client == nil {
		cfg.Client = flywheel.NewClient(cfg.DB)
	}
	return mustNew(t, cfg)
}

// send serves one write through h: method on target, with body as JSON.
func send(t testing.TB, h http.Handler, method, target, body string) *httptest.ResponseRecorder {
	t.Helper()
	return sendWith(t, h, context.Background(), method, target, body, http.Header{"Content-Type": {"application/json"}})
}

// sendWith serves one request through h on ctx, with header.
func sendWith(t testing.TB, h http.Handler, ctx context.Context, method, target, body string, header http.Header) *httptest.ResponseRecorder {
	t.Helper()
	req := httptest.NewRequestWithContext(ctx, method, target, strings.NewReader(body))
	maps.Copy(req.Header, header)
	rec := httptest.NewRecorder()
	h.ServeHTTP(rec, req)
	return rec
}

// statementCounter counts the statements a hooked executor runs.
type statementCounter struct {
	mu sync.Mutex
	n  int
}

// before is the hook that counts.
func (c *statementCounter) before(context.Context, string, []any) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.n++
	return nil
}

// count returns how many statements ran.
func (c *statementCounter) count() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.n
}

// counted wraps db so its statements are counted.
func counted(t testing.TB, db flywheel.Executor) (flywheel.Executor, *statementCounter) {
	t.Helper()
	wrapped := stmthook.Wrap(db)
	var c statementCounter
	stmthook.Install(t, wrapped, stmthook.Hook{Before: c.before})
	return wrapped, &c
}

// writeTarget is a write route's path with its wildcards filled with x, for a
// request that never reaches a control.
func writeTarget(rt *route) string {
	r := strings.NewReplacer("{id}", "x", "{queue}", "x", "{slug}", "x", "{name}", "x", "{node}", "x")
	return r.Replace(rt.path)
}
