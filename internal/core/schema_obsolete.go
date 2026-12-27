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
	const kind, spec = "barrier_kind", "barrier_spec"
	if want.Name != "jobs" || has(want)(kind) || !has(found)(kind) ||
		!slices.ContainsFunc([]string{"on_end", "on_children_end", "source_job_id"}, has(found)) {
		return nil
	}
	return slices.DeleteFunc(slices.Clone(found.Columns), func(c expectedColumn) bool { return c.Name != kind && c.Name != spec })
}

// convertObsolete converts what an older release wrote to the obsolete columns and drops
// them, in one transaction opened by inTx, with the statements that did so when the schema
// file was applied. They leave alone what is converted, and every job of this release.
//
// On PostgreSQL it takes the lock on jobs first, as the file does with its first statement.
// A runner of this release may be running, and a job it ends has then ended before the
// conversion looks at the job's group, or ends when the group's list is there to see. Without
// the lock each could take the other for unfinished, and nothing would enqueue what follows.
func convertObsolete(ctx context.Context, d Dialect, inTx func(context.Context, func(Executor) error) error,
	lockTimeout time.Duration,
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
	if d == DialectPostgres {
		statements = slices.Insert(statements, 0, lockJobsSQL)
	}
	if err := inTx(ctx, func(tx Executor) error {
		if err := setLocalLockTimeout(ctx, tx, lockTimeout); err != nil {
			return err
		}
		return runSchemaStatements(ctx, tx, statements)
	}); err != nil {
		return fmt.Errorf("convert again, as %s does, what an older release put back: %w", f.name, err)
	}
	return nil
}
