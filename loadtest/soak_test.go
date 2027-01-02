//go:build loadtest && unix

package loadtest

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
)

// TestSoakChild is the entry point of the soak's child processes when the soak
// runs inside this test binary: the supervisor re-runs the binary restricted to
// this test, with FLYWHEEL_SOAK_CHILD set and the child's configuration on
// stdin. In an ordinary test run the variable is unset and it returns at once.
func TestSoakChild(t *testing.T) {
	if os.Getenv(SoakChildEnv) != "1" {
		return
	}
	if code := RunSoakChild(context.Background(), os.Stdin, os.Stdout, os.Stderr); code != 0 {
		t.Fatalf("the soak child exited with status %d", code)
	}
}

// TestSoakFailoverHelper is the failover command the short soak runs: this test
// binary again, which terminates every backend the run opened. The soak passes
// FLYWHEEL_SOAK_APP_PREFIX to its failover command; in an ordinary test run it is
// unset and this returns at once.
//
// It is a stand-in, and a mild one: every connection drops at once, as in a
// failover, but the server answers again immediately. A container restart is the
// local stand-in with a real outage, and a managed database's own failover is the
// real test.
func TestSoakFailoverHelper(t *testing.T) {
	prefix := os.Getenv(soakAppPrefixEnv)
	if prefix == "" {
		return
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, os.Getenv(databaseURLEnv))
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	var n int
	if err := conn.QueryRow(ctx, `
		SELECT count(*) FROM (
			SELECT pg_terminate_backend(pid) AS ended FROM pg_stat_activity
			WHERE starts_with(application_name, $1) AND pid <> pg_backend_pid()
		) s WHERE ended`, prefix).Scan(&n); err != nil {
		t.Fatalf("terminate the run's backends: %v", err)
	}
	fmt.Printf("failover stand-in: terminated %d backends\n", n)
}

// TestSoakShortRunPostgres is the soak end to end against a real server, sized
// to fit a CI job: two worker processes and a scheduler process for about three
// minutes, with every fault kind injected at least once and a failover command run
// part way through. Its jobs are under a limit, of few enough keys that it binds.
//
// It asserts every invariant passes, every process exit is explained, every fault
// window recovers inside the envelope, and the workload really exercised what the
// checks judge: commits and rollbacks, effects and follow-ups. It does not assert
// the plateau, which a run this short cannot reach.
func TestSoakShortRunPostgres(t *testing.T) {
	dsn := requireDSN(t)
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("locate the test binary: %v", err)
	}

	cfg := Config{
		DSN:  dsn,
		Mix:  WorkloadSoak,
		Seed: 1,
		Jobs: 40, Processes: 2, Runners: 1, Workers: 4,
		Lease: 8 * time.Second, ReclaimGrace: 8 * time.Second, SweepInterval: time.Second,
		RetentionMaxAge: 30 * time.Second, RetentionInterval: 5 * time.Second,
		CheckInterval: 2 * time.Second, SampleInterval: 5 * time.Second,
		LimitKeys: 10, LimitCap: 2,
		Duration: 180 * time.Second, Timeout: 8 * time.Minute,
		FaultEvery: 15 * time.Second,
		FaultKinds: strings.Join(SoakFaultKinds(), ","),
		FailoverCmd: shellQuote(exe) +
			" -test.run='^TestSoakFailoverHelper$' -test.count=1 -test.timeout=0",
		FailoverAt: "70s",
	}
	report, err := Run(context.Background(), cfg)
	if err != nil {
		t.Errorf("Run: %v", err)
	}
	s := report.Soak
	if s == nil {
		t.Fatalf("the report carries no soak account; errors: %v", report.Errors)
	}
	t.Cleanup(func() {
		// The logs are kept for a reader when something failed; a test that
		// failed prints the tail of each unexpected exit's log instead.
		if s.LogDir != "" && !t.Failed() {
			_ = os.RemoveAll(filepath.Join(os.TempDir(), s.LogDir))
		}
	})

	for _, c := range s.Checks {
		if c.Name == checkPlateau {
			continue
		}
		if c.Verdict != VerdictPass {
			t.Errorf("check %s = %s (%d of %d): %s", c.Name, c.Verdict, c.Violations, c.Checked, c.Detail)
		}
	}
	if len(s.Checks) != 10 {
		t.Errorf("got %d checks, want 10", len(s.Checks))
	}

	kinds := map[string]int{}
	for _, w := range s.Windows {
		kinds[w.Kind]++
		if !w.Recovered || !w.InsideEnvelope {
			t.Errorf("window %s at %s: recovered %v, inside the envelope %v: %s",
				w.Kind, w.InjectedAt.Sub(report.StartedAt), w.Recovered, w.InsideEnvelope, w.Detail)
		}
		if f := w.Failover; f != nil && f.ExitStatus != 0 {
			t.Errorf("the failover command exited %d: %s %s", f.ExitStatus, f.Error, f.Output)
		}
	}
	for _, k := range append(SoakFaultKinds(), faultFailover) {
		if kinds[k] == 0 {
			t.Errorf("no %s window was injected (windows: %v)", k, kinds)
		}
	}

	for _, inc := range s.Incarnations {
		if !inc.Expected {
			t.Errorf("%s ended unexpectedly: %s\n%s", inc.ID, inc.Exit, inc.LogTail)
		}
		if inc.EndedAt.IsZero() {
			t.Errorf("%s was never reaped", inc.ID)
		}
	}

	tx := s.Transactions
	if tx.Committed == 0 || tx.RolledBack == 0 {
		t.Errorf("transactions: %+v, want commits and deliberate rollbacks", tx)
	}
	if s.Effects.Jobs == 0 || s.Effects.Replays == 0 {
		t.Errorf("effects: %+v, want effect jobs whose retries were deduplicated", s.Effects)
	}
	for _, c := range s.Checks {
		if c.Name == checkFollowUps && c.Checked == 0 {
			t.Errorf("follow-ups-complete checked no parent: %+v", c)
		}
	}
	if s.Workload.Discovered == 0 {
		t.Errorf("workload: %+v, want runtime-created jobs", s.Workload)
	}
	if len(s.KeptSchemas) != 0 {
		t.Errorf("the run kept its schemas %v", s.KeptSchemas)
	}
	assertSchemasDropped(t, dsn, report.Schema, s.Ledger.Schema)
}

// assertSchemasDropped checks the run left no schema behind.
func assertSchemasDropped(t *testing.T, dsn string, schemas ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	conn, err := pgx.Connect(ctx, dsn)
	if err != nil {
		t.Fatalf("connect: %v", err)
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	for _, schema := range schemas {
		if schema == "" {
			t.Error("the report names no schema")
			continue
		}
		var n int
		if err := conn.QueryRow(ctx, `SELECT count(*) FROM pg_namespace WHERE nspname = $1`, schema).Scan(&n); err != nil {
			t.Fatalf("look for schema %s: %v", schema, err)
		}
		if n != 0 {
			t.Errorf("schema %s was left behind", schema)
		}
	}
}

// shellQuote quotes s for sh.
func shellQuote(s string) string {
	return "'" + strings.ReplaceAll(s, "'", `'\''`) + "'"
}
