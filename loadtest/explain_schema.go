//go:build loadtest

package loadtest

import (
	"context"
	"fmt"
)

// explainSession is how a characterization's schema and connections differ from
// the claim's.
type explainSession struct {
	// Conns is the work pool's size.
	Conns int
	// UTC runs every session in UTC, the zone of a seed that spans days and of
	// every window bound over it, so whatever the server derives from a time in
	// the session's zone, and every time a plan prints, reads in the zone the
	// fixture was written in.
	UTC bool
	// Storage is the tables' storage condition.
	Storage StorageCondition
}

// explainSchema is a characterization's own schema, with the runtime's tables
// and full index set, and a work pool on it.
type explainSchema struct {
	admin pgdb
	db    pgdb
	name  string
}

// openExplainSchema provisions a schema for one characterization; close drops
// it. On an error it has already cleaned up, and the schema it returns carries
// only the name it had reached, for the report of the failed run.
func openExplainSchema(ctx context.Context, dsn string, session explainSession) (explainSchema, error) {
	admin, err := openPool(dsn, 2)
	if err != nil {
		return explainSchema{}, fmt.Errorf("loadtest: open admin pool: %w", err)
	}
	s := explainSchema{admin: admin, name: newSchemaName()}
	if err = createSchema(ctx, admin, s.name); err != nil {
		closePool(admin)
		return explainSchema{name: s.name}, err
	}
	scoped := withSearchPath(dsn, s.name)
	if session.UTC {
		scoped += "&timezone=UTC"
	}
	if s.db, err = openPool(scoped, session.Conns); err != nil {
		s.close(ctx)
		return explainSchema{name: s.name}, fmt.Errorf("loadtest: open work pool: %w", err)
	}
	if err = installSchema(ctx, s.db, IndexesFull, session.Storage); err != nil {
		s.close(ctx)
		return explainSchema{name: s.name}, err
	}
	return s, nil
}

// close closes the work pool and drops the schema, even when ctx is done: a run
// that aborted halfway would otherwise leave a million rows behind, and the next
// one would measure against a full disk.
func (s explainSchema) close(ctx context.Context) {
	closePool(s.db)
	_ = dropSchema(context.WithoutCancel(ctx), s.admin, s.name)
	closePool(s.admin)
}
