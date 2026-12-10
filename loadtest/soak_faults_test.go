//go:build loadtest && unix

package loadtest

import (
	"context"
	"fmt"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeTarget is a faultTarget that records what it was asked to inject and
// recovers at once.
type fakeTarget struct {
	mu       sync.Mutex
	injected []string
}

func (*fakeTarget) prepare(*SoakWindow) {}

func (f *fakeTarget) inject(_ context.Context, w *SoakWindow) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.injected = append(f.injected, w.Kind)
	w.Target = "fake"
	return nil
}

func (f *fakeTarget) recovered(context.Context, *SoakWindow) (bool, error) { return true, nil }

func (f *fakeTarget) finish(*SoakWindow) {}

// TestSoakFailoverCmdRecorded proves a failing failover command is recorded as
// such, with its exit status, its output and how long it ran, and that it does
// not stop the soak: the next scheduled fault still fires.
func TestSoakFailoverCmdRecorded(t *testing.T) {
	t.Parallel()

	target := &fakeTarget{}
	start := time.Now()
	loop := &faultLoop{
		sched: newFaultSchedule(300*time.Millisecond, time.Minute, 50*time.Millisecond,
			[]string{faultKillWorker}, []time.Duration{50 * time.Millisecond}),
		target:      target,
		start:       start,
		deadlines:   map[string]time.Duration{faultFailover: time.Minute, faultKillWorker: time.Minute},
		poll:        10 * time.Millisecond,
		failoverCmd: "echo going down; exit 3",
		redact:      newRedactor(""),
	}

	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		loop.run(ctx, stop)
	}()
	for len(loop.all()) < 2 && ctx.Err() == nil {
		time.Sleep(10 * time.Millisecond)
	}
	close(stop)
	<-done

	windows := loop.all()
	if len(windows) < 2 {
		t.Fatalf("got %d windows, want the failover and the fault after it", len(windows))
	}
	fw := windows[0]
	if fw.Kind != faultFailover || fw.Failover == nil {
		t.Fatalf("first window = %+v, want the failover", fw)
	}
	f := fw.Failover
	if f.ExitStatus != 3 {
		t.Errorf("ExitStatus = %d, want 3", f.ExitStatus)
	}
	if !strings.Contains(f.Output, "going down") {
		t.Errorf("Output = %q, want the command's output", f.Output)
	}
	if f.DurationSeconds <= 0 {
		t.Errorf("DurationSeconds = %v, want how long the command ran", f.DurationSeconds)
	}
	if f.Command != "echo going down; exit 3" {
		t.Errorf("Command = %q, want the command as configured", f.Command)
	}
	if f.Error == "" {
		t.Error("a command that exited non-zero must say so in Error")
	}
	if windows[1].Kind != faultKillWorker {
		t.Errorf("second window = %q, want the kill-worker the schedule had due next", windows[1].Kind)
	}
	c := faultsRecoveredCheck(windows)
	if c.Verdict != VerdictFail {
		t.Errorf("faults-recovered = %+v, want a failure: a failover command failed", c)
	}
}

// TestSoakFailoverOutputIsRedacted proves a failover command's output, and its
// command line, never carry the target's credentials into the report.
func TestSoakFailoverOutputIsRedacted(t *testing.T) {
	t.Parallel()

	const dsn = "postgres://soak:hunter2@db.internal:5432/app?sslmode=require"
	redact := newRedactor(dsn)
	cmd := "echo " + dsn + "; echo host=db password=hunter2; echo postgresql://other:s3cret@x/y"
	f := runFailoverCmd(context.Background(), cmd, nil, time.Minute, redact)
	for _, secret := range []string{"hunter2", "s3cret"} {
		if strings.Contains(f.Output, secret) || strings.Contains(f.Command, secret) {
			t.Errorf("a secret survived redaction: command %q, output %q", f.Command, f.Output)
		}
	}
	if !strings.Contains(f.Output, "db.internal:5432/app") {
		t.Errorf("Output = %q, want the redacted target's host and database kept", f.Output)
	}

	// A long password is stripped wherever it appears; a short one only from a
	// DSN or a password setting, so ordinary words that contain it survive.
	long := newRedactor("postgres://u:correct-horse@h/db")
	if got := long("PGPASSWORD=correct-horse psql"); strings.Contains(got, "correct-horse") {
		t.Errorf("a long bare password survived: %q", got)
	}
	short := newRedactor("postgres://soak:soak@127.0.0.1:55433/soak")
	if got := short("docker restart flywheel-soak-pg"); got != "docker restart flywheel-soak-pg" {
		t.Errorf("a short password mangled ordinary text: %q", got)
	}
	if got := short("postgres://soak:soak@127.0.0.1:55433/soak"); strings.Contains(got, ":soak@") {
		t.Errorf("a short password survived in its DSN: %q", got)
	}
}

// TestSoakFailoverTimeoutKillsTheGroup proves a command that outlives its timeout
// is killed with everything it started, and recorded as timed out.
func TestSoakFailoverTimeoutKillsTheGroup(t *testing.T) {
	t.Parallel()

	started := time.Now()
	f := runFailoverCmd(context.Background(), "sleep 30 & sleep 30; echo never", nil, 300*time.Millisecond,
		newRedactor(""))
	if !f.TimedOut {
		t.Errorf("TimedOut = false, want true: %+v", f)
	}
	if elapsed := time.Since(started); elapsed > 15*time.Second {
		t.Errorf("runFailoverCmd took %s: the group outlived the timeout", elapsed)
	}
	if strings.Contains(f.Output, "never") {
		t.Errorf("Output = %q: the command ran past its timeout", f.Output)
	}
}

// TestSoakFaultScheduleRotatesDefersAndWaits pins the schedule's rules: the
// rotation is due on its grid, a failover wins a tie, nothing is due while a
// window is open or during the gap after it, a missed grid point collapses
// instead of bunching, and nothing is due at or after the end.
func TestSoakFaultScheduleRotatesDefersAndWaits(t *testing.T) {
	t.Parallel()

	s := func(n int) time.Duration { return time.Duration(n) * time.Second }
	sched := newFaultSchedule(s(10), s(100), s(3), []string{"a", "b"}, []time.Duration{s(30)})

	expectNone := func(now int) {
		t.Helper()
		if kind, _, ok := sched.due(s(now)); ok {
			t.Fatalf("at %ds: %q is due, want nothing", now, kind)
		}
	}
	expect := func(now int, wantKind string, wantDue int) {
		t.Helper()
		kind, due, ok := sched.due(s(now))
		if !ok || kind != wantKind || due != s(wantDue) {
			t.Fatalf("at %ds: due = (%q, %s, %v), want (%q, %ds)", now, kind, due, ok, wantKind, wantDue)
		}
		sched.injected(kind, s(now))
	}

	expectNone(9)
	expect(10, "a", 10)
	expectNone(11) // the window is open
	sched.closed(s(12))
	expectNone(14) // the quiet gap
	expect(20, "b", 20)
	sched.closed(s(21))
	// At 30s the failover and the rotation fall due together: the failover goes.
	expect(30, faultFailover, 30)
	// It recovers slowly; the rotation's 40s and 50s grid points pass meanwhile.
	sched.closed(s(55))
	expectNone(57)
	// Deferred, not bunched: the one rotation fault still owed, due at 30s when
	// the failover won the tie, fires after the gap...
	expect(58, "a", 30)
	sched.closed(s(59))
	// ...and the next is due on the grid after it, not at the missed 50s.
	expectNone(61)
	expect(62, "b", 60)
	sched.closed(s(66))
	expectNone(100) // the run is over
}

// TestSoakSweepCountsFromItsStart proves a recovery window counts only a sweep
// that started after the fault. A sweep that began before it and was reported
// just after, as happens when the fault schedule and the sweep ticker line up,
// proves nothing about the scheduler's recovery.
func TestSoakSweepCountsFromItsStart(t *testing.T) {
	t.Parallel()

	s := &soak{}
	p := &soakProc{id: "scheduler.1"}
	fault := time.Now()
	s.onLine(p, fmt.Sprintf("SOAK swept 4 %d", fault.Add(-50*time.Millisecond).UnixNano()))
	if s.sweptAfter(fault, "") {
		t.Fatal("a sweep that started before the fault counted as one after it")
	}
	if got := s.reclaimedBetween(fault.Add(-time.Second), fault); got != 4 {
		t.Errorf("reclaimedBetween = %d, want the 4 the sweep reported", got)
	}
	s.onLine(p, fmt.Sprintf("SOAK swept 0 %d", fault.Add(30*time.Second).UnixNano()))
	if !s.sweptAfter(fault, "scheduler.1") || s.sweptAfter(fault, "scheduler.2") {
		t.Error("a sweep that started after the fault must count, for its own incarnation only")
	}
}

// TestSoakRecoveryIsJudgedFromTheFaultsEffect proves a window's recovery is
// judged from when the fault took effect, not from the decision to inject it. A
// failover is judged from the later of its command's return and the end of the
// outage the probe saw, and cannot be judged while the probe still fails: a
// failover command may return before the failover has even begun, and work done
// before the outage proves nothing about recovering from it.
func TestSoakRecoveryIsJudgedFromTheFaultsEffect(t *testing.T) {
	t.Parallel()

	start := time.Now()
	sec := func(n float64) time.Time { return start.Add(time.Duration(n * float64(time.Second))) }
	s := &soak{probe: &outageProbe{}}

	terminate := &SoakWindow{Kind: faultTerminateBackends, InjectedAt: sec(0), JudgedFrom: sec(0.05)}
	if from, ok := s.recoveryFrom(terminate); !ok || !from.Equal(sec(0.05)) {
		t.Errorf("terminate-backends judged from %v (%v), want when the terminations returned", from, ok)
	}

	// The command returned at 2s; the database went down at 3s and came back at 8s.
	failover := &SoakWindow{Kind: faultFailover, InjectedAt: sec(0), JudgedFrom: sec(2)}
	if from, ok := s.recoveryFrom(failover); !ok || !from.Equal(sec(2)) {
		t.Fatalf("before any outage: judged from %v (%v), want the command's return", from, ok)
	}
	s.probe.observe(sec(3), false)
	if _, ok := s.recoveryFrom(failover); ok {
		t.Fatal("a failover was judged while the probe still saw the database down")
	}
	s.probe.observe(sec(8), true)
	if from, ok := s.recoveryFrom(failover); !ok || !from.Equal(sec(8)) {
		t.Errorf("after the outage: judged from %v (%v), want the outage's end", from, ok)
	}
	if !failover.JudgedFrom.Equal(sec(8)) {
		t.Errorf("JudgedFrom = %v, want the outage's end recorded on the window", failover.JudgedFrom)
	}
}
