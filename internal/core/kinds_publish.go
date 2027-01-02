package core

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

// KindRecord is one kind of the published catalog in the job_kinds table: the
// KindInfo the publishing registry reported for it, the publisher of its last
// publish, and when it was first and last published.
type KindRecord struct {
	KindInfo
	PublishedBy      string    `json:"published_by"`
	FirstPublishedAt time.Time `json:"first_published_at"`
	PublishedAt      time.Time `json:"published_at"`
}

// PublishKindsOpts configures PublishKindsWithOptions. Its zero value records
// the process's executor identity (host:pid) as the publisher.
type PublishKindsOpts struct {
	Publisher string // recorded as published_by; empty selects the process's executor identity (host:pid)
}

// kindRecordColumns are the job_kinds columns a publish of a kind already listed
// overwrites: every one but the key and first_published_at.
//
//nolint:gochecknoglobals // a fixed column list
var kindRecordColumns = []string{
	"description", "args_schema", "example_args", "queue", "priority", "max_attempts", "timeout_ms",
	"executor_class", "validates_args", "custom_backoff", "classifies_errors", "published_by", "published_at",
	"on_end", "expires_in_ms", "limit_name",
}

// kindColumns are job_kinds' columns, in the order a publish binds them and
// kindDest scans them. They are named rather than selected with *, so a read
// of a database whose schema is older than the binary fails naming the column
// it lacks.
const kindColumns = `kind, description, args_schema, example_args, queue, priority, max_attempts, timeout_ms, ` +
	`executor_class, validates_args, custom_backoff, classifies_errors, published_by, first_published_at, ` +
	`published_at, on_end, expires_in_ms, limit_name`

// kindColumnCount is how many values one catalog row binds.
const kindColumnCount = 18

// listKindsSQL reads the whole catalog, ordered by kind.
const listKindsSQL = `SELECT ` + kindColumns + ` FROM job_kinds ORDER BY kind`

// publishKindsSQL returns the statement that upserts n catalog rows, each
// binding kindColumnCount values in kindColumns' order:
//
//	INSERT INTO job_kinds (kind, …, limit_name) VALUES ($1, …, $18), …
//	ON CONFLICT (kind) DO UPDATE SET description = excluded.description, …
//
// A kind already listed takes every column of kindRecordColumns from the
// publish, and keeps its first_published_at. The placeholders are written
// straight into the text, so building it costs one allocation whatever n is.
func publishKindsSQL(n int) string {
	const head = `INSERT INTO job_kinds (` + kindColumns + `) VALUES `
	var b strings.Builder
	b.Grow(len(head) + n*(kindColumnCount*6+4) + 64*len(kindRecordColumns))
	b.WriteString(head)
	writeValueRows(&b, n, kindColumnCount)
	b.WriteString(` ON CONFLICT (kind) DO UPDATE SET `)
	for i, col := range kindRecordColumns {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(col + " = excluded." + col)
	}
	return b.String()
}

// kindDest returns where a row selected as kindColumns scans to: r's fields, in
// the list's order.
func kindDest(r *jobKindRow) []any {
	return []any{
		&r.Kind, &r.Description, &r.ArgsSchema, &r.ExampleArgs, &r.Queue, &r.Priority, &r.MaxAttempts,
		&r.TimeoutMs, &r.ExecutorClass, &r.ValidatesArgs, &r.CustomBackoff, &r.ClassifiesErrors, &r.PublishedBy,
		&r.FirstPublishedAt, &r.PublishedAt, &r.OnEnd, &r.ExpiresInMs, &r.LimitName,
	}
}

// PublishKinds writes reg's catalog to the job_kinds table, so a process
// without the registry (an API, the CLI) reads it with ListKinds. It is
// PublishKindsWithOptions with the zero PublishKindsOpts.
func PublishKinds(ctx context.Context, db Executor, reg *Registry) error {
	return PublishKindsWithOptions(ctx, db, reg, PublishKindsOpts{})
}

// PublishKindsWithOptions upserts one job_kinds row per kind reg registers, in
// one statement: a new kind is inserted, and a listed one takes the registry's
// KindInfo, the publisher, and the publish time, keeping its first publish
// time. The publish time is now, in UTC: the database's on PostgreSQL, read
// once, unless the context carries a clock, and the process's on SQLite. It
// never deletes a
// row, so a kind no release registers any more stays listed with an old
// published_at, and an empty registry publishes nothing. The statement runs on
// db's pool, committing on its own, or joins db's transaction when db is one.
//
// Two releases publishing at once during a rolling deploy each upsert their own
// kinds; for a kind both register, the last writer's KindInfo wins. A database
// without the job_kinds table fails the call, naming the table; nothing at
// startup reads it.
func PublishKindsWithOptions(ctx context.Context, db Executor, reg *Registry, opts PublishKindsOpts) error {
	if db == nil {
		return fmt.Errorf("flywheel: PublishKinds: db is nil")
	}
	if reg == nil {
		return fmt.Errorf("flywheel: PublishKinds: registry is nil")
	}
	kinds := reg.Kinds()
	if len(kinds) == 0 {
		return nil
	}
	now, err := clockOf(ctx, db).read(ctx, db)
	if err != nil {
		return fmt.Errorf("flywheel: PublishKinds: %w", err)
	}
	now = now.UTC()
	publisher := opts.Publisher
	if publisher == "" {
		publisher = executorIdentity()
	}
	args := make([]any, 0, len(kinds)*kindColumnCount)
	for _, k := range kinds {
		var timeoutMs *int
		if k.TimeoutMs > 0 {
			ms := k.TimeoutMs
			timeoutMs = &ms
		}
		var expiresInMs *int64
		if k.ExpiresInMs > 0 {
			ms := k.ExpiresInMs
			expiresInMs = &ms
		}
		var limitName *string
		if k.LimitName != "" {
			limitName = &k.LimitName
		}
		var onEnd jsonText
		if len(k.OnEnd) > 0 {
			if onEnd, err = json.Marshal(k.OnEnd); err != nil {
				return fmt.Errorf("flywheel: PublishKinds: %w", err)
			}
		}
		args = append(args,
			k.Kind, k.Description, jsonOrNull(jsonText(k.ArgsSchema)), jsonOrNull(jsonText(k.ExampleArgs)),
			k.Queue, k.Priority, k.MaxAttempts, timeoutMs, string(k.ExecutorClass), k.ValidatesArgs, k.CustomBackoff,
			k.ClassifiesErrors, publisher, now, now, jsonOrNull(onEnd), expiresInMs, limitName)
	}
	_, err = withSQLiteTimes(db).Exec(ctx, publishKindsSQL(len(kinds)), args...)
	if err != nil {
		return fmt.Errorf("flywheel: PublishKinds: %w", err)
	}
	return nil
}

// ListKinds returns every kind of the published catalog, sorted by kind. It
// returns every row, not MaxReadLimit of them: the catalog lists a host's
// kinds, which its code bounds, and a cut catalog would hide a kind. A database
// without the job_kinds table fails the call.
func ListKinds(ctx context.Context, db Executor) ([]KindRecord, error) {
	if db == nil {
		return nil, fmt.Errorf("flywheel: ListKinds: db is nil")
	}
	rows, err := readKinds(ctx, db)
	if err != nil {
		return nil, fmt.Errorf("flywheel: ListKinds: %w", err)
	}
	out := make([]KindRecord, len(rows))
	for i, row := range rows {
		out[i] = KindRecord{
			KindInfo: KindInfo{
				Kind:             row.Kind,
				Description:      row.Description,
				ArgsSchema:       storedJSON(row.ArgsSchema),
				ExampleArgs:      storedJSON(row.ExampleArgs),
				Queue:            row.Queue,
				Priority:         row.Priority,
				MaxAttempts:      row.MaxAttempts,
				ExecutorClass:    ExecutorClass(row.ExecutorClass),
				ValidatesArgs:    row.ValidatesArgs,
				CustomBackoff:    row.CustomBackoff,
				ClassifiesErrors: row.ClassifiesErrors,
			},
			PublishedBy:      row.PublishedBy,
			FirstPublishedAt: row.FirstPublishedAt,
			PublishedAt:      row.PublishedAt,
		}
		out[i].TimeoutMs, out[i].ExpiresInMs, out[i].LimitName = deref(row.TimeoutMs), deref(row.ExpiresInMs), deref(row.LimitName)
		// Best effort, like a JobDetail's: a list that does not decode is a hand-written row.
		if stored := storedJSON(row.OnEnd); stored != nil && json.Unmarshal(stored, &out[i].OnEnd) != nil {
			out[i].OnEnd = nil
		}
	}
	return out, nil
}

// readKinds reads every catalog row on db's pool, or in db's transaction when db
// is one, ordered by kind.
func readKinds(ctx context.Context, db Executor) ([]jobKindRow, error) {
	return queryAll(ctx, withSQLiteTimes(db), kindDest, listKindsSQL)
}

// storedJSON returns a nullable JSON column as the raw message it holds, nil for
// SQL NULL, which the column scans as the text null.
func storedJSON(j jsonText) json.RawMessage {
	if len(j) == 0 || bytes.Equal(j, []byte("null")) {
		return nil
	}
	return json.RawMessage(j)
}
