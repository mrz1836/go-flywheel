package core

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// 0004_continuations.sql converts jobs.barrier_kind and jobs.barrier_spec, and drops them.
// They can come back: the Migrate of a release from before that file adds every column its
// own last schema has and the database lacks. Its processes write to them then, and end
// jobs without a look at what follows those. So nothing of this release starts on such a
// database (SchemaOutdatedError), and Migrate converts what is in the columns and drops them
// again (convertObsolete).

const (
	// continuationsVersion is the version of 0004_continuations.sql.
	continuationsVersion = 4
	// conversionStart begins the comment of that file below which every statement can run
	// again on a database that has the two columns again.
	conversionStart = "-- From here on the file converts "
	// lockJobsSQL takes the lock that dropping a column needs.
	lockJobsSQL = `LOCK TABLE jobs IN ACCESS EXCLUSIVE MODE`
	// obsoleteKind and obsoleteSpec are the two columns: a barrier's kind, and the rest of it.
	// The second holds nothing by itself.
	obsoleteKind = "barrier_kind"
	obsoleteSpec = "barrier_spec"
)

// obsoleteColumns returns the columns of found, a database's copy of want, that
// 0004_continuations.sql dropped and that are there again. Without a column that the same
// file adds, found is from before it, and nothing is obsolete yet.
func obsoleteColumns(want, found expectedTable) []expectedColumn {
	has := func(t expectedTable) func(name string) bool {
		return func(name string) bool {
			_, ok := t.column(name)
			return ok
		}
	}
	if want.Name != "jobs" || has(want)(obsoleteKind) || !has(found)(obsoleteKind) ||
		!slices.ContainsFunc([]string{"on_end", "on_children_end", "source_job_id"}, has(found)) {
		return nil
	}
	return slices.DeleteFunc(slices.Clone(found.Columns), func(c expectedColumn) bool {
		return c.Name != obsoleteKind && c.Name != obsoleteSpec
	})
}

// convertObsolete converts what an older release wrote to the obsolete columns and drops
// them, in one transaction opened by inTx, with the statements that did so when the schema
// file was applied. They leave alone what is converted, and every job of this release. want
// is the latest schema.
//
// It looks for the columns again once it has the table to itself. SQLite has no lock for a
// whole Migrate, so another process that starts at the same moment may have converted them
// since the caller looked, and then there is nothing left to do. The statements read both
// columns, so where barrier_spec is missing, it is added first, empty.
//
// On PostgreSQL it takes the lock on jobs first, as the file does with its first statement.
// A runner of this release may be running, and a job it ends has then ended before the
// conversion looks at the job's group, or ends when the group's list is there to see. Without
// the lock each could take the other for unfinished, and nothing would enqueue what follows.
func convertObsolete(ctx context.Context, d Dialect, inTx func(context.Context, func(Executor) error) error,
	want expectedSchema, lockTimeout time.Duration,
) error {
	files, err := schemaFiles(d)
	if err != nil {
		return err
	}
	f := files[continuationsVersion-1]
	start := strings.Index(f.sql, conversionStart)
	if start < 0 {
		return fmt.Errorf("schema file %s: no comment begins %q", f.name, conversionStart)
	}
	statements := splitStatements(f.sql[start:])
	before, err := expectedSchemaAt(d, continuationsVersion-1)
	if err != nil {
		return err
	}
	old, _ := before.table("jobs")
	jobs, _ := want.table("jobs")
	if err := inTx(ctx, func(tx Executor) error {
		if err := setLocalLockTimeout(ctx, tx, lockTimeout); err != nil {
			return err
		}
		if d == DialectPostgres {
			if _, err := tx.Exec(ctx, lockJobsSQL); err != nil {
				return err
			}
		}
		found, err := readTableColumns(ctx, tx, []string{jobs.Name})
		if err != nil {
			return err
		}
		switch len(obsoleteColumns(jobs, found[jobs.Name])) {
		case 0:
			return nil
		case 1:
			spec, _ := old.column(obsoleteSpec)
			if _, err := tx.Exec(ctx, addColumnDDL(d, jobs.Name, spec)); err != nil {
				return err
			}
		}
		return runSchemaStatements(ctx, tx, statements)
	}); err != nil {
		return fmt.Errorf("convert again, as %s does, what an older release put back: %w", f.name, err)
	}
	return nil
}
