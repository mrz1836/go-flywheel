package main

import (
	"context"
	"fmt"
	"strings"
	"time"

	flywheel "github.com/mrz1836/go-flywheel"
	"github.com/spf13/cobra"
)

// newMigrateCmd builds `flywheel migrate`: stand up or update the schema.
//
// It is also the upgrade. A release's schema change is additive, so
// migrating a database an older release installed adds what is missing and
// leaves the rest, and on PostgreSQL binaries still running the older release
// keep working against the result. The exception is a database of v0.50.0 or an
// older release, two of whose columns are converted and dropped: that release is
// stopped first (docs/UPGRADING.md). On SQLite it also rewrites in UTC any time an
// earlier release stored in another zone, so that release is stopped first. The
// report says what was added, so an operator upgrading a live system sees the
// change rather than inferring it.
//
// For a live PostgreSQL database with workers attached, --concurrently builds
// new indexes without blocking writers and --lock-timeout bounds how long a
// schema change may queue behind a long transaction (see the upgrade runbook in
// docs/INTEGRATING.md). Both are no-ops on SQLite.
func newMigrateCmd(configPath *string) *cobra.Command {
	var (
		concurrently bool
		lockTimeout  time.Duration
	)
	cmd := &cobra.Command{
		Use:   "migrate",
		Short: "Create or upgrade the flywheel schema",
		Long: "Create or upgrade the flywheel schema.\n\n" +
			"On SQLite it also rewrites in UTC any time an earlier release stored in another zone: stop that\n" +
			"release's processes first, since they would misread the rewritten times.",
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			cfg, db, err := loadAndOpen(cmd.Context(), *configPath)
			if err != nil {
				return err
			}
			defer db.close()

			ctx := cmd.Context()
			gaps, err := flywheel.InspectSchema(ctx, db.ex)
			if err != nil {
				return fmt.Errorf("migrate: inspect schema: %w", err)
			}
			if err := flywheel.MigrateWithOptions(ctx, db.ex, flywheel.MigrateOpts{
				Concurrently: concurrently, LockTimeout: lockTimeout,
			}); err != nil {
				return fmt.Errorf("migrate: %w", err)
			}
			_, _ = fmt.Fprintf(cmd.OutOrStdout(), "schema up to date (%s)\n", dbLabel(cfg))
			if added := describeAdded(gaps); added != "" {
				_, _ = fmt.Fprintf(cmd.OutOrStdout(), "added: %s\n", added)
			}
			return nil
		},
	}
	cmd.Flags().BoolVar(&concurrently, "concurrently", false,
		"PostgreSQL: build new indexes with CREATE INDEX CONCURRENTLY, without blocking writers; an interrupt lets a unique index that is being built finish first")
	cmd.Flags().DurationVar(&lockTimeout, "lock-timeout", 0,
		"PostgreSQL: fail a schema statement that waits longer than this for its table lock (0 waits indefinitely)")
	return cmd
}

// migrateOnStart brings the schema up to date for the commands that migrate as
// a side effect of doing something else — `flywheel serve` at startup and
// `flywheel doctor` on a schema that is out of date — where the operator passed no
// migration flags. A PostgreSQL database may be live then, with older binaries
// still claiming and finalizing jobs. A SQLite one must not be: Migrate rewrites
// in UTC the times an earlier release stored in another zone, and that release's
// binary misreads them, so it is stopped first (docs/DATABASE.md, "Time").
//
// It builds any missing index concurrently: a plain CREATE INDEX holds a SHARE
// lock on its table for the whole build, and the first new-release `serve`
// against a loaded jobs table would stall every claim and finalize until the
// build finished. Concurrently is a no-op on SQLite, harmless on an empty
// database, and also repairs an invalid performance index an interrupted
// `flywheel migrate --concurrently` left behind — which a plain Migrate reports as
// drift, failing the start until someone re-ran the migration by hand.
//
// It sets no LockTimeout: a daemon that failed its start whenever a long
// transaction held a table for a few seconds would crash-loop at exactly the
// moments a database is busiest. An operator who wants the bound runs `flywheel
// migrate --lock-timeout` before the deploy, as the upgrade runbook says. A
// SIGTERM ends the wait instead, and the next start carries on. The one it does
// not end is a unique index's concurrent build, which waits for the transactions
// already open and is left to finish, with a log line that names the index.
func migrateOnStart(ctx context.Context, db flywheel.Executor) error {
	return flywheel.MigrateWithOptions(ctx, db, flywheel.MigrateOpts{Concurrently: true})
}

// describeAdded lists the tables and columns a migration brought, or the empty
// string when the schema was already complete. A brand-new database lists every
// table, which is accurate and short.
func describeAdded(gaps []flywheel.SchemaDrift) string {
	names := make([]string, len(gaps))
	for i, g := range gaps {
		names[i] = g.String()
	}
	return strings.Join(names, ", ")
}
