package core

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"time"

	"github.com/mrz1836/go-foundation/clock"
)

// defaultReconcileInterval is the cadence of the declared-periodic reconcile when
// SchedulerConfig.ReconcileInterval is zero, and the cadence at which a start-up
// apply that failed is retried whatever the interval. A pass with nothing missing
// is one indexed read that writes nothing, so a minute bounds how long a deleted
// schedule stays gone at negligible cost.
const defaultReconcileInterval = time.Minute

// configurePeriodics validates and copies cfg's declared periodics onto s and
// resolves the reconcile interval.
//
// Every declaration is validated here, at construction, rather than when Run
// first applies it: a malformed declaration is a wiring bug the host fixes in
// source, and a Node that accepted one would log the same failure every minute
// instead of refusing to start.
func (s *Scheduler) configurePeriodics(cfg SchedulerConfig) error {
	periodics, err := copyPeriodics("Periodics", cfg.Periodics)
	if err != nil {
		return fmt.Errorf("jobs: scheduler config: %w", err)
	}
	s.periodics = periodics
	s.reconcileInterval = resolveReconcileInterval(cfg.ReconcileInterval)
	return nil
}

// copyPeriodics validates specs, refusing one that is malformed or a slug
// declared twice, and returns a deep copy, so a caller that reuses its slice or
// its ArgsTemplate buffers cannot change what the Scheduler declares. name is
// what the caller calls specs, for the error of one that has no slug.
func copyPeriodics(name string, specs []PeriodicSpec) ([]PeriodicSpec, error) {
	periodics := make([]PeriodicSpec, len(specs))
	seen := make(map[string]struct{}, len(specs))
	for i, spec := range specs {
		if err := spec.validate(); err != nil {
			if spec.Slug == "" {
				return nil, fmt.Errorf("%s[%d]: %w", name, i, err)
			}
			return nil, fmt.Errorf("periodic %q: %w", spec.Slug, err)
		}
		if _, dup := seen[spec.Slug]; dup {
			return nil, fmt.Errorf("periodic %q is declared more than once: %w", spec.Slug, ErrValidation)
		}
		seen[spec.Slug] = struct{}{}
		spec.ArgsTemplate = bytes.Clone(spec.ArgsTemplate)
		periodics[i] = spec
	}
	return periodics, nil
}

// resolveReconcileInterval resolves SchedulerConfig.ReconcileInterval: an
// explicit positive value as given, zero to the one-minute default, and a
// negative value to zero, which turns the reconcile pass off.
func resolveReconcileInterval(d time.Duration) time.Duration {
	switch {
	case d < 0:
		return 0
	case d == 0:
		return defaultReconcileInterval
	default:
		return d
	}
}

// reconcileCadence is the reconcile activity's tick interval: the configured
// interval, or the default when the pass is off and the activity runs only to
// retry a start-up apply that failed.
func (s *Scheduler) reconcileCadence() time.Duration {
	if s.reconcileInterval > 0 {
		return s.reconcileInterval
	}
	return defaultReconcileInterval
}

// reconcileEnabled reports whether this Scheduler runs the reconcile activity:
// either the reconcile pass is on, whatever is declared so far, since
// ReplacePeriodics can declare the first definition later, or a declaration Run
// could not apply at start is still waiting to be retried.
func (s *Scheduler) reconcileEnabled() bool {
	return s.reconcileInterval > 0 || s.hasPendingPeriodics()
}

// reconcileFinished reports whether the reconcile activity has no work left for
// the rest of Run: the pass is off and nothing is waiting to be retried. It is
// the activity's done hook, so its goroutine exits once the retry has landed.
func (s *Scheduler) reconcileFinished() bool {
	return s.reconcileInterval <= 0 && !s.hasPendingPeriodics()
}

// hasPendingPeriodics reports whether a declaration Run could not apply is still
// waiting to be retried.
func (s *Scheduler) hasPendingPeriodics() bool {
	s.periodicsMu.Lock()
	defer s.periodicsMu.Unlock()
	return len(s.pendingPeriodics) > 0
}

// takePeriodicsTurn waits until nothing else writes the declared definitions
// (Scheduler.periodicsTurn), or until ctx ends, whose error it then returns. The
// caller calls release when its own writes are done.
func (s *Scheduler) takePeriodicsTurn(ctx context.Context) (release func(), err error) {
	release = func() { <-s.periodicsTurn }
	select {
	case s.periodicsTurn <- struct{}{}:
		// Free: taken even when ctx has ended, which the caller's own work finds.
		return release, nil
	default:
	}
	select {
	case s.periodicsTurn <- struct{}{}:
		return release, nil
	case <-ctx.Done():
		return nil, ctx.Err()
	}
}

// slugSet returns the set of specs' slugs, or nil for no specs.
func slugSet(specs []PeriodicSpec) map[string]struct{} {
	if len(specs) == 0 {
		return nil
	}
	set := make(map[string]struct{}, len(specs))
	for i := range specs {
		set[specs[i].Slug] = struct{}{}
	}
	return set
}

// applyDeclaredPeriodics is Run's start-up apply: it upserts every declared
// periodic with UpsertPeriodic's semantics, so a missing definition is inserted,
// a changed one updated, and an unchanged one keeps its next_run_at cursor.
//
// It never fails Run. A declaration that cannot be applied — the database is
// unreachable as the Node starts — is logged and kept pending, and the reconcile
// activity retries it, for the same reason an unreachable database does not fail
// the schema check: an outage must not turn into a crash.
func (s *Scheduler) applyDeclaredPeriodics(ctx context.Context) {
	s.applyPeriodics(ctx, &s.periodics)
}

// applyPendingPeriodics upserts each declaration still pending and keeps only the
// ones that failed.
//
// Only the failures are retried, never the whole declaration set. A retry
// re-sends Active, so re-applying a declaration that already landed would undo
// an operator's SetPeriodicActive(false) on every pass for as long as some other
// declaration kept failing. Once a declaration has been applied it belongs to the
// insert-only reconcile pass, which never touches an existing row.
//
// A failure is logged at error with how many declarations are still pending, and
// the success that follows one is logged at info. A declaration that lands on a
// definition an operator paused is logged at info, with its slug, when it was
// paused, and the type of the actor who paused it, read from the row the upsert
// updated: the apply updated its definition and left the pause, so the schedule
// does not fire. Each declaration lands once per start, so each paused one is
// logged once per start. A clean start with nothing paused logs nothing.
func (s *Scheduler) applyPendingPeriodics(ctx context.Context) {
	s.applyPeriodics(ctx, &s.pendingPeriodics)
}

// applyPeriodics upserts the declarations in from, the field that holds them, and
// leaves pendingPeriodics holding those that failed. See applyPendingPeriodics
// for what it logs.
//
// from is read twice. With nothing in it there is nothing to wait for the turn
// for, and a start must not wait then. What counts is what it holds once the turn
// is taken: whatever held the turn before may have replaced it.
func (s *Scheduler) applyPeriodics(ctx context.Context, from *[]PeriodicSpec) {
	read := func() []PeriodicSpec {
		s.periodicsMu.Lock()
		defer s.periodicsMu.Unlock()
		return *from
	}
	if len(read()) == 0 {
		return
	}
	release, err := s.takePeriodicsTurn(ctx)
	if err != nil {
		return // Shutting down: what is pending stays so, as below.
	}
	defer release()
	pending := read()
	if len(pending) == 0 {
		return
	}

	var (
		failed []PeriodicSpec
		errs   []error
	)
	for i, spec := range pending {
		if ctx.Err() != nil {
			// Shutting down: what is left stays pending, and a cancellation is not
			// a failure worth logging.
			failed = append(failed, pending[i:]...)
			break
		}
		prior, err := upsertPeriodic(ctx, s.db, spec, PeriodicDeclared)
		if err != nil {
			failed = append(failed, spec)
			errs = append(errs, err)
			continue
		}
		s.logIfPaused(ctx, prior)
	}
	s.setPendingPeriodics(ctx, failed)
	if len(errs) > 0 {
		s.logMaintenanceError(ctx, "jobs: declared periodic apply failed", errors.Join(errs...),
			"pending", len(failed), "retry_in", s.reconcileCadence().String())
	}
}

// setPendingPeriodics records what a start-up apply has left to retry. With
// nothing left after a failure it logs that every declaration is applied, once,
// for whoever waits for the failure to end.
func (s *Scheduler) setPendingPeriodics(ctx context.Context, pending []PeriodicSpec) {
	s.periodicsMu.Lock()
	recovered := s.applyFailed && len(pending) == 0
	s.pendingPeriodics, s.applyFailed = pending, len(pending) > 0
	declared := len(s.periodics)
	s.periodicsMu.Unlock()
	if recovered {
		s.logger.InfoContext(ctx, "jobs: declared periodics applied", "periodics", declared)
	}
}

// logIfPaused logs a declared definition that an operator paused, given the row
// its declaration was just applied to: the definition is updated and does not
// fire. A row the declaration inserted is the zero row, which is not paused.
func (s *Scheduler) logIfPaused(ctx context.Context, row jobPeriodicRow) {
	if row.PausedAt == nil {
		return
	}
	s.logger.InfoContext(ctx, "jobs: declared periodic is paused",
		"slug", row.Slug, "paused_at", *row.PausedAt, "paused_by_type", row.PausedByType)
}

// reconcileOnce is the reconcile activity's pass. It first retries any
// declaration the start-up apply could not land, on every Scheduler, then —
// when the pass is on, and only on the leader — runs the insert-only reconcile
// over every other declaration.
//
// A declaration still pending is left out of the reconcile. It was never
// created, so re-creating it there would log drift where there was only a failed
// apply; and one that keeps failing must hold back only itself, not the
// re-creation of every other declared slug.
func (s *Scheduler) reconcileOnce(ctx context.Context) {
	s.applyPendingPeriodics(ctx)
	if s.reconcileInterval <= 0 {
		return
	}
	ctx, release, leads := LeaderScope(ctx, s)
	defer release()
	if !leads {
		return
	}
	if _, err := s.ReconcilePeriodics(ctx); err != nil {
		s.logMaintenanceError(ctx, "jobs: periodic reconcile failed", err)
	}
}

// ReconcilePeriodics re-creates every declared periodic whose row is missing and
// reports how many it re-created. It only ever inserts: a declared definition that
// exists — active or not, paused or not, edited by hand or not — is left exactly
// as it is. A re-created definition is written from its declaration with
// next_run_at at its first fire time after now, so it neither fires at once nor
// backfills what it missed, and each is logged once, at warn.
//
// It is safe beside other Schedulers declaring the same periodics: the insert does
// nothing when the slug exists (job_periodics' slug index is unique), and only the
// Scheduler whose insert landed counts and logs it.
//
// The pass reads the declared slugs in one indexed query and writes only what is
// missing, so a pass with nothing missing writes nothing. A failure to re-create
// one definition does not stop the others; every failure is returned, joined, with
// the count of those that landed.
//
// It parallels Tick and Sweep: the reconcile activity calls it every
// ReconcileInterval, on the leader alone, and a host driving its own
// maintenance loop can call it directly, whether or not this Scheduler leads.
// It does not apply a changed declaration — Run does that on start, and
// ReplacePeriodics when it changes — and it skips a declaration Run's start-up
// apply has not landed yet, which that apply's retry owns: one that was never
// created is never reported as re-created. It returns (0, nil) without touching
// the database when nothing is left to check. A pass and a ReplacePeriodics take
// turns, each waiting for the other as long as its ctx allows, so a pass never
// re-creates what the call has just stopped declaring.
func (s *Scheduler) ReconcilePeriodics(ctx context.Context) (int, error) {
	release, err := s.takePeriodicsTurn(ctx)
	if err != nil {
		return 0, fmt.Errorf("jobs: reconcile periodics: %w", err)
	}
	defer release()
	specs := s.appliedPeriodics()
	if len(specs) == 0 {
		return 0, nil
	}
	slugs := make([]string, len(specs))
	for i := range specs {
		slugs[i] = specs[i].Slug
	}
	ex := withSQLiteTimes(s.db)
	present, err := presentPeriodicSlugs(ctx, ex, slugs)
	if err != nil {
		return 0, fmt.Errorf("jobs: reconcile periodics: %w", err)
	}
	exists := make(map[string]struct{}, len(present))
	for _, slug := range present {
		exists[slug] = struct{}{}
	}

	// Now is read once, and only when something is missing: on PostgreSQL the
	// database's, so every re-created definition's first fire counts from it.
	var now time.Time
	pinned := false
	created := 0
	var errs []error
	for _, spec := range specs {
		if _, ok := exists[spec.Slug]; ok {
			continue
		}
		if err := ctx.Err(); err != nil {
			errs = append(errs, fmt.Errorf("jobs: reconcile periodics: %w", err))
			break
		}
		if !pinned {
			if ctx, now, err = pinNow(ctx, ex); err != nil {
				return created, fmt.Errorf("jobs: reconcile periodics: %w", err)
			}
			pinned = true
		}
		row, inserted, err := insertPeriodic(ctx, ex, spec, PeriodicDeclared, now)
		if err != nil {
			errs = append(errs, fmt.Errorf("jobs: reconcile periodic %q: %w", spec.Slug, err))
			continue
		}
		if !inserted {
			// Another Scheduler re-created it between the read and this insert; the
			// one whose insert landed reports it.
			continue
		}
		created++
		s.logger.WarnContext(ctx, "jobs: declared periodic was missing and has been re-created",
			"slug", spec.Slug, "kind", spec.Kind, "next_run_at", row.NextRunAt)
	}
	return created, errors.Join(errs...)
}

// ReplacePeriodicsOpts configures a ReplacePeriodicsWithOptions call. The zero
// value switches off only what the Scheduler declared before, which is what
// ReplacePeriodics does.
type ReplacePeriodicsOpts struct {
	// Disable names more definitions to switch off, by slug: those this Scheduler
	// does not declare, such as the ones an earlier release of the host left
	// behind. Each is treated as one that specs leaves out. A slug that specs names
	// too is refused.
	Disable []string
}

// ReplacePeriodics makes specs the periodics this Scheduler declares, in place of
// those it declared before (SchedulerConfig.Periodics, or the specs of an earlier
// call), and applies them to the database in one transaction. A host changes its
// schedules with it while it runs; the database ends as a restart with specs in
// SchedulerConfig.Periodics would leave it, and what is no longer declared is
// switched off.
//
// This function performs the following steps:
//   - Resolves the context's actor (WithActor; the system when there is none),
//     and validates specs and copies them, before anything is read.
//   - Upserts each of specs as Run does on start: a missing definition is
//     inserted, a changed one updated, one whose cadence changed fires next at
//     its first fire time after now, and any other keeps its next fire. Active is
//     applied too, so a definition switched off by hand is on again. A paused one
//     takes its new definition, stays paused, and is logged at info ("jobs:
//     declared periodic is paused").
//   - Switches off each definition this Scheduler declared before and specs leaves
//     out. The row keeps its history, its pause and its next fire. A slug with no
//     definition, or whose definition is off already, is left alone.
//   - Writes one AuditActivated or AuditDeactivated entry, as SetPeriodicActive
//     does, for each definition there was that this switched on or off, attributed
//     to the actor.
//   - Once that has committed, declares specs: from then on the reconcile keeps
//     them present, and what is still waiting on Run's start-up apply is dropped.
//
// Parameters:
//   - ctx: carries cancellation, the actor, and a clock (clock.WithClock) whose
//     now the next fires are computed from, one for the whole call; without one,
//     on PostgreSQL, it is the database's now(), and on SQLite the process's.
//   - specs: every definition to declare. Nil declares none, and switches off
//     every one declared before.
//
// Returns an error wrapping ErrValidation for a spec that NewScheduler would
// refuse or an actor the history can't record; otherwise the context's error or
// the database's. On an error neither the rows nor the declaration change, with
// one exception: when the connection is lost or ctx ends during the commit, the
// rows may have changed while the Scheduler still declares the old specs. Calling
// again with the same arguments repairs that.
//
// Notes:
//   - A definition left out is switched off even when another process still
//     declares it, since the row does not say who does. That process's reconcile
//     leaves it off; its next start switches it on again.
//   - A definition declared again later catches up from the next fire it kept, by
//     its CatchUp policy.
//   - A fire that a tick has already begun completes, with the args the tick read.
//   - It works before Run, while it runs and after it has returned, whether or not
//     this Scheduler leads, and is safe for concurrent use. It waits, for as long
//     as ctx allows, for a start-up apply or a reconcile pass in progress.
func (s *Scheduler) ReplacePeriodics(ctx context.Context, specs []PeriodicSpec) error {
	return s.ReplacePeriodicsWithOptions(ctx, specs, ReplacePeriodicsOpts{})
}

// ReplacePeriodicsWithOptions is ReplacePeriodics with explicit options: Disable
// switches off more than what this Scheduler declared before.
func (s *Scheduler) ReplacePeriodicsWithOptions(ctx context.Context, specs []PeriodicSpec, opts ReplacePeriodicsOpts) error {
	actor, err := resolveActor(ctx)
	if err != nil {
		return err
	}
	declared, err := copyPeriodics("specs", specs)
	if err != nil {
		return fmt.Errorf("flywheel: replace periodics: %w", err)
	}
	names := slugSet(declared)
	for _, slug := range opts.Disable {
		if _, both := names[slug]; both {
			return fmt.Errorf("flywheel: replace periodics: periodic %q is both declared and disabled: %w", slug, ErrValidation)
		}
	}

	// Held until the new specs are in place. Released at the commit, it would let
	// the start-up apply's retry write the old specs over the new rows.
	release, err := s.takePeriodicsTurn(ctx)
	if err != nil {
		return fmt.Errorf("flywheel: replace periodics: %w", err)
	}
	defer release()

	// Every slug the call touches, with its spec, or nil to switch it off.
	targets := make(map[string]*PeriodicSpec, len(opts.Disable)+len(declared))
	s.periodicsMu.Lock()
	for i := range s.periodics {
		targets[s.periodics[i].Slug] = nil
	}
	s.periodicsMu.Unlock()
	for _, slug := range opts.Disable {
		targets[slug] = nil
	}
	for i := range declared {
		targets[declared[i].Slug] = &declared[i]
	}
	prior := make([]jobPeriodicRow, 0, len(targets))
	if err := inTx(ctx, s.db, func(ex Executor) error {
		_, now, err := pinNow(ctx, ex)
		if err != nil {
			return err
		}
		ctx := clock.WithClock(ctx, clock.NewFixedClock(now))
		// In slug order, as in every other process, so two calls that lock the
		// same rows wait for each other and never deadlock.
		for _, slug := range slices.Sorted(maps.Keys(targets)) {
			row, err := replacePeriodic(ctx, ex, actor, slug, targets[slug])
			if err != nil {
				return fmt.Errorf("periodic %q: %w", slug, err)
			}
			if targets[slug] != nil {
				prior = append(prior, row)
			}
		}
		return nil
	}); err != nil {
		return fmt.Errorf("flywheel: replace periodics: %w", err)
	}

	s.periodicsMu.Lock()
	s.periodics = declared
	s.periodicsMu.Unlock()
	s.setPendingPeriodics(ctx, nil)
	for i := range prior {
		s.logIfPaused(ctx, prior[i])
	}
	return nil
}

// replacePeriodic applies spec to slug's definition on ex, a transaction, or with
// a nil spec switches it off, unless there is none or it is off already. It
// records a definition it switched on or off, and returns the row as it was, or
// the zero row when there was none.
//
// Whichever it does, it reads the row under a lock, and goes by that one read: the
// flag the history records is the one the write replaces, whatever another writer
// does meanwhile.
func replacePeriodic(
	ctx context.Context, ex Executor, actor Actor, slug string, spec *PeriodicSpec,
) (jobPeriodicRow, error) {
	if spec == nil {
		row, _, err := lockPeriodicBySlug(ctx, ex, slug)
		if err != nil || !deref(row.IsActive) {
			return row, err
		}
		return row, writePeriodicActive(ctx, ex, actor, row, false)
	}
	row, err := upsertPeriodicWith(ctx, ex, *spec, PeriodicDeclared, lockPeriodicBySlug)
	if err != nil || row.ID == "" {
		return row, err
	}
	return row, auditPeriodicActive(ctx, ex, actor, clockOf(ctx, ex), row, spec.Active)
}

// appliedPeriodics returns the declarations the start-up apply is done with: all
// but those still pending.
func (s *Scheduler) appliedPeriodics() []PeriodicSpec {
	s.periodicsMu.Lock()
	defer s.periodicsMu.Unlock()
	pending := slugSet(s.pendingPeriodics)
	return slices.DeleteFunc(slices.Clone(s.periodics), func(spec PeriodicSpec) bool {
		_, waits := pending[spec.Slug]
		return waits
	})
}

// periodicSlugsSQL reads which of a list of slugs have a definition: %s is the
// parenthesized list (bindList).
const periodicSlugsSQL = `SELECT slug FROM job_periodics WHERE slug IN %s`

// presentPeriodicSlugs returns those of slugs that have a definition, on ex, in
// one indexed read.
func presentPeriodicSlugs(ctx context.Context, ex Executor, slugs []string) ([]string, error) {
	var args sqlArgs
	return queryStrings(ctx, ex, fmt.Sprintf(periodicSlugsSQL, args.bindList(slugs)), args.vals...)
}
