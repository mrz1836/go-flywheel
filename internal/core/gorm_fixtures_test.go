package core

import (
	"context"
	"testing"
	"time"

	"github.com/mrz1836/go-foundation/clock"
	"github.com/mrz1836/go-foundation/ids"
	"github.com/stretchr/testify/require"
	"gorm.io/gorm"
	"gorm.io/gorm/clause"
	"gorm.io/gorm/schema"
)

// The runtime's row structs carry no ORM metadata: every statement the runtime
// runs names its table and columns. Many fixtures in these tests still write
// and read rows through GORM, so this file gives GORM, in the tests alone, what
// it needs to do that as it always did: each row's table, and the defaults a
// row takes when GORM inserts it, which the columns' DEFAULT clauses would
// otherwise have supplied for a field the fixture left zero. GORM's own column
// names (the snake case of each field's name) are the columns' names already.

func (jobRow) TableName() string                 { return "jobs" }
func (jobRunRow) TableName() string              { return "job_runs" }
func (jobPeriodicRow) TableName() string         { return "job_periodics" }
func (jobRunFinishRow) TableName() string        { return "job_run_finishes" }
func (jobStatsHourlyRow) TableName() string      { return "job_stats_hourly" }
func (jobStatsProgressRow) TableName() string    { return "job_stats_progress" }
func (jobAuditRow) TableName() string            { return "job_audit" }
func (jobKindRow) TableName() string             { return "job_kinds" }
func (jobErrorGroupHourlyRow) TableName() string { return "job_error_groups_hourly" }
func (jobQueueSampleRow) TableName() string      { return "job_queue_samples" }
func (jobNodeRow) TableName() string             { return "job_nodes" }
func (jobQueueRow) TableName() string            { return "job_queues" }
func (jobRunLogRow) TableName() string           { return "job_run_logs" }
func (limiterBucketRow) TableName() string       { return "limiter_buckets" }
func (limiterHoldRow) TableName() string         { return "limiter_holds" }

// BeforeCreate defaults a job a fixture inserts through GORM as an insert
// through the runtime would: it mints the id, stamps the times from the
// context's clock, requires a kind, and fills the queue, state, priority,
// attempt budget, args, tags and metadata a fixture leaves zero.
//
//nolint:gocognit,gocyclo // a flat sequence of independent field defaults and checks
func (j *jobRow) BeforeCreate(tx *gorm.DB) error {
	now := clock.ClockFrom(tx.Statement.Context).Now(tx.Statement.Context)
	if j.ID == "" {
		j.ID = ids.NewID()
	}
	if j.CreatedAt.IsZero() {
		j.CreatedAt = now
	}
	if j.UpdatedAt.IsZero() {
		j.UpdatedAt = now
	}
	if j.Kind == "" {
		return newValidationError("kind", "is required")
	}
	if j.Queue == "" {
		j.Queue = defaultQueue
	}
	if j.State == "" {
		j.State = string(StateAvailable)
	}
	if !JobState(j.State).Valid() {
		return newValidationError("state", "is not a recognized job state")
	}
	if j.Priority == 0 {
		j.Priority = defaultPriority
	}
	if j.MaxAttempts == 0 {
		j.MaxAttempts = defaultMaxAttempts
	}
	if len(j.Tags) == 0 {
		j.Tags = jsonText("[]")
	}
	if len(j.Args) == 0 {
		j.Args = jsonText("{}")
	}
	if len(j.Metadata) == 0 {
		j.Metadata = jsonText("{}")
	}
	if j.ScheduledAt.IsZero() {
		j.ScheduledAt = now
	}
	return nil
}

// BeforeCreate defaults a run a fixture inserts through GORM as the runtime's
// own insert does (newRunRow).
func (r *jobRunRow) BeforeCreate(tx *gorm.DB) error {
	row, err := newRunRow(tx.Statement.Context, *r)
	*r = row
	return err
}

// BeforeCreate defaults a periodic definition a fixture inserts through GORM
// as the runtime's own insert does (newPeriodicRow), and fills the columns
// whose defaults are not a zero value: the active flag, the queue, the args
// template and the fire history.
func (p *jobPeriodicRow) BeforeCreate(tx *gorm.DB) error {
	*p = newPeriodicRow(tx.Statement.Context, *p)
	if p.IsActive == nil {
		active := true
		p.IsActive = &active
	}
	if p.Queue == "" {
		p.Queue = "periodic"
	}
	if len(p.ArgsTemplate) == 0 {
		p.ArgsTemplate = jsonText("{}")
	}
	if len(p.RecentJobs) == 0 {
		p.RecentJobs = jsonText("[]")
	}
	return nil
}

// BeforeSave checks a periodic definition a fixture writes through GORM as the
// runtime's own insert does (checkPeriodicRow). A bare model, as a column map
// update uses, has nothing to check.
func (p *jobPeriodicRow) BeforeSave(tx *gorm.DB) error {
	if p.ID == "" && p.Slug == "" && p.Kind == "" {
		return nil
	}
	row, err := checkPeriodicRow(tx.Statement.Context, *p)
	*p = row
	return err
}

// BeforeCreate fills an audit entry's details, whose column defaults to an
// empty object, when a fixture leaves them empty.
func (a *jobAuditRow) BeforeCreate(*gorm.DB) error {
	if len(a.Details) == 0 {
		a.Details = jsonText("{}")
	}
	return nil
}

// BeforeCreate fills a node row's runners and kinds, whose columns default to
// an empty array, when a fixture leaves them empty.
func (n *jobNodeRow) BeforeCreate(*gorm.DB) error {
	if len(n.Runners) == 0 {
		n.Runners = jsonText("[]")
	}
	if len(n.Kinds) == 0 {
		n.Kinds = jsonText("[]")
	}
	return nil
}

// softDeleteJobAt marks job id deleted at at, as a host retiring a job does:
// the row stays, with deleted_at set, and the runtime leaves it out.
func softDeleteJobAt(t testing.TB, db Executor, id string, at time.Time) {
	t.Helper()
	_, err := db.Exec(context.Background(), `UPDATE jobs SET deleted_at = $1 WHERE id = $2`, at, id)
	require.NoError(t, err)
}

// openGORM opens a GORM handle for these tests, with the soft delete of a job
// (jobSoftDelete) installed.
func openGORM(dialector gorm.Dialector, opts ...gorm.Option) (*gorm.DB, error) {
	db, err := gorm.Open(dialector, opts...)
	if err != nil {
		return nil, err
	}
	if err := db.Use(jobSoftDelete{}); err != nil {
		return nil, err
	}
	return db, nil
}

// jobSoftDelete gives the GORM handles these tests open the soft delete of a
// job that GORM's DeletedAt field once gave the job row: a statement GORM
// builds on the jobs model leaves soft-deleted jobs out, a delete through it
// sets deleted_at to GORM's NowFunc instead of removing the row, and Unscoped
// lifts both. Raw SQL and Table("jobs") are not scoped, as they never were.
type jobSoftDelete struct{}

// Name implements gorm.Plugin.
func (jobSoftDelete) Name() string { return "flywheel-test:jobs-soft-delete" }

// Initialize implements gorm.Plugin.
func (jobSoftDelete) Initialize(db *gorm.DB) error {
	scope := func(tx *gorm.DB) {
		if onLiveJobs(tx.Statement) {
			scopeLiveJobs(tx.Statement)
		}
	}
	if err := db.Callback().Query().Before("gorm:query").Register("flywheel-test:jobs-live-query", scope); err != nil {
		return err
	}
	if err := db.Callback().Row().Before("gorm:row").Register("flywheel-test:jobs-live-row", scope); err != nil {
		return err
	}
	if err := db.Callback().Update().Before("gorm:update").Register("flywheel-test:jobs-live-update", scope); err != nil {
		return err
	}
	return db.Callback().Delete().Before("gorm:delete").Register("flywheel-test:jobs-soft-delete", softDeleteJobs)
}

// onLiveJobs reports whether stmt is one GORM builds on the jobs model, without
// Unscoped.
func onLiveJobs(stmt *gorm.Statement) bool {
	return stmt.Schema != nil && stmt.Schema.Table == "jobs" && !stmt.Unscoped && stmt.SQL.Len() == 0
}

// scopeLiveJobs adds deleted_at IS NULL to stmt's conditions, once, as GORM's
// soft-delete query clause did, grouping a lone OR condition first so the scope
// applies to all of it.
func scopeLiveJobs(stmt *gorm.Statement) {
	if _, ok := stmt.Clauses["soft_delete_enabled"]; ok {
		return
	}
	if c, ok := stmt.Clauses["WHERE"]; ok {
		if where, ok := c.Expression.(clause.Where); ok && len(where.Exprs) >= 1 {
			for _, expr := range where.Exprs {
				if or, ok := expr.(clause.OrConditions); ok && len(or.Exprs) == 1 {
					where.Exprs = []clause.Expression{clause.And(where.Exprs...)}
					c.Expression = where
					stmt.Clauses["WHERE"] = c
					break
				}
			}
		}
	}
	stmt.AddClause(clause.Where{Exprs: []clause.Expression{
		clause.Eq{Column: clause.Column{Table: clause.CurrentTable, Name: "deleted_at"}, Value: nil},
	}})
	stmt.Clauses["soft_delete_enabled"] = clause.Clause{}
}

// softDeleteJobs turns a delete GORM builds on the jobs model into the update
// GORM's soft delete sent: deleted_at set to NowFunc, on the rows the delete's
// conditions and the model's primary key select, live ones only.
func softDeleteJobs(tx *gorm.DB) {
	stmt := tx.Statement
	if tx.Error != nil || !onLiveJobs(stmt) {
		return
	}
	stmt.AddClause(clause.Set{{Column: clause.Column{Name: "deleted_at"}, Value: tx.NowFunc()}})
	_, queryValues := schema.GetIdentityFieldValuesMap(stmt.Context, stmt.ReflectValue, stmt.Schema.PrimaryFields)
	column, values := schema.ToQueryValues(stmt.Table, stmt.Schema.PrimaryFieldDBNames, queryValues)
	if len(values) > 0 {
		stmt.AddClause(clause.Where{Exprs: []clause.Expression{clause.IN{Column: column, Values: values}}})
	}
	scopeLiveJobs(stmt)
	stmt.AddClauseIfNotExists(clause.Update{})
	stmt.Build(tx.Callback().Update().Clauses...)
}
