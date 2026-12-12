-- go-flywheel schema, version 1, for SQLite: the runtime's fifteen tables.
--
-- Migrate applies each numbered file once, in a transaction, and records it in
-- job_schema_migrations with the SHA-256 of its bytes. A released file never
-- changes: a schema change is a new file, under the same name for PostgreSQL.
-- Indexes are not in these files: Migrate applies them afterwards, from
-- IndexSet.
--
-- SQLite stores each table's CREATE TABLE text as written, so the types keep
-- the spelling every earlier release used (JSON, numeric for a boolean), and a
-- comment goes between statements, never inside one.

-- One row per job, from enqueue to its final state. deleted_at is a host's
-- soft delete.
CREATE TABLE jobs (
    id                text,
    created_at        datetime NOT NULL,
    updated_at        datetime NOT NULL,
    metadata          JSON NOT NULL DEFAULT '{}',
    kind              text NOT NULL,
    queue             text NOT NULL DEFAULT 'default',
    args              JSON NOT NULL,
    priority          integer NOT NULL DEFAULT 100,
    state             text NOT NULL DEFAULT 'available',
    attempt           integer NOT NULL DEFAULT 0,
    max_attempts      integer NOT NULL DEFAULT 25,
    timeout_ms        integer,
    scheduled_at      datetime NOT NULL,
    leased_until      datetime,
    lease_token       text,
    unique_key        text,
    unique_active_key text,
    parent_job_id     text,
    executor_class    text NOT NULL DEFAULT '',
    finalized_at      datetime,
    barrier_kind      text,
    barrier_spec      JSON,
    tags              JSON NOT NULL DEFAULT '[]',
    deleted_at        datetime,
    PRIMARY KEY (id)
);

-- One row per attempt: inserted before the worker runs, updated when it
-- finishes.
CREATE TABLE job_runs (
    id                text,
    job_id            text NOT NULL,
    attempt           integer NOT NULL,
    kind              text NOT NULL DEFAULT '',
    queue             text NOT NULL DEFAULT '',
    executor_class    text NOT NULL DEFAULT '',
    executor_id       text NOT NULL,
    started_at        datetime NOT NULL,
    finished_at       datetime,
    outcome           text NOT NULL,
    error_class       text,
    error_message     text,
    error_payload     JSON,
    output            JSON,
    duration_ms       integer,
    queue_wait_ms     integer,
    cost_micros       integer,
    enqueued_children integer NOT NULL DEFAULT 0,
    error_fingerprint text,
    job_state         text,
    superseded        numeric NOT NULL DEFAULT false,
    progress          JSON,
    progress_at       datetime,
    created_at        datetime NOT NULL,
    PRIMARY KEY (id)
);

-- The periodic schedules.
CREATE TABLE job_periodics (
    id               text,
    slug             text NOT NULL,
    kind             text NOT NULL,
    args_template    JSON NOT NULL DEFAULT '{}',
    queue            text NOT NULL DEFAULT 'periodic',
    cron_expr        text,
    interval_seconds integer,
    next_run_at      datetime NOT NULL,
    last_enqueued_at datetime,
    is_active        numeric NOT NULL DEFAULT true,
    source           text NOT NULL DEFAULT '',
    paused_at        datetime,
    paused_by_type   text NOT NULL DEFAULT '',
    paused_by_id     text NOT NULL DEFAULT '',
    paused_reason    text NOT NULL DEFAULT '',
    recent_jobs      JSON NOT NULL DEFAULT '[]',
    created_at       datetime NOT NULL,
    updated_at       datetime NOT NULL,
    PRIMARY KEY (id)
);

-- The database limiter's rate reservoirs, one per resource.
CREATE TABLE limiter_buckets (
    resource                text,
    tokens                  integer NOT NULL,
    refilled_at             datetime NOT NULL,
    updated_at              datetime NOT NULL,
    max_concurrent_override integer,
    rate_override           integer,
    burst_override          integer,
    PRIMARY KEY (resource)
);

-- The database limiter's concurrency grants.
CREATE TABLE limiter_holds (
    token      text,
    resource   text NOT NULL,
    n          integer NOT NULL,
    expires_at datetime NOT NULL,
    PRIMARY KEY (token)
);

-- The finish log: one entry per finished run, keyed by when it finished.
CREATE TABLE job_run_finishes (
    finished_at datetime,
    run_id      text,
    PRIMARY KEY (finished_at, run_id)
);

-- The stats rollup: each UTC hour's runs, per kind and queue.
CREATE TABLE job_stats_hourly (
    bucket_start_unix integer,
    kind              text,
    queue             text,
    attempts          integer NOT NULL,
    success           integer NOT NULL,
    error             integer NOT NULL,
    timeout           integer NOT NULL,
    snooze            integer NOT NULL,
    cancelled         integer NOT NULL,
    crashed           integer NOT NULL,
    superseded        integer NOT NULL,
    discarded         integer NOT NULL,
    enqueued          integer NOT NULL DEFAULT 0,
    dur_count         integer NOT NULL,
    dur_sum_ms        integer NOT NULL,
    dur_max_ms        integer NOT NULL,
    dur_p50_ms        integer NOT NULL,
    dur_p95_ms        integer NOT NULL,
    dur_p99_ms        integer NOT NULL,
    dur_hist          JSON NOT NULL,
    slowest_run_id    text,
    wait_count        integer NOT NULL,
    wait_sum_ms       integer NOT NULL,
    wait_max_ms       integer NOT NULL,
    wait_p95_ms       integer NOT NULL,
    wait_hist         JSON NOT NULL,
    cost_micros_sum   integer NOT NULL,
    hist_version      integer NOT NULL,
    rolled_at         datetime NOT NULL,
    PRIMARY KEY (bucket_start_unix, kind, queue)
);

-- The hours the stats rollup covers: one row.
CREATE TABLE job_stats_progress (
    id                integer,
    covered_from_unix integer NOT NULL,
    covered_to_unix   integer NOT NULL,
    retain_from_unix  integer NOT NULL,
    version           integer NOT NULL,
    updated_at        datetime NOT NULL,
    PRIMARY KEY (id)
);

-- The control history: who changed what, and why.
CREATE TABLE job_audit (
    id          text,
    created_at  datetime NOT NULL,
    target_type text NOT NULL,
    target_id   text NOT NULL,
    action      text NOT NULL,
    actor_type  text NOT NULL,
    actor_id    text NOT NULL DEFAULT '',
    reason      text NOT NULL DEFAULT '',
    source      text NOT NULL DEFAULT '',
    request_id  text NOT NULL DEFAULT '',
    details     JSON NOT NULL DEFAULT '{}',
    PRIMARY KEY (id)
);

-- The published kind catalog.
CREATE TABLE job_kinds (
    kind               text,
    description        text NOT NULL DEFAULT '',
    args_schema        JSON,
    example_args       JSON,
    queue              text NOT NULL DEFAULT '',
    priority           integer NOT NULL DEFAULT 0,
    max_attempts       integer NOT NULL DEFAULT 0,
    timeout_ms         integer,
    executor_class     text NOT NULL DEFAULT '',
    validates_args     numeric NOT NULL DEFAULT false,
    custom_backoff     numeric NOT NULL DEFAULT false,
    classifies_errors  numeric NOT NULL DEFAULT false,
    published_by       text NOT NULL DEFAULT '',
    first_published_at datetime NOT NULL,
    published_at       datetime NOT NULL,
    PRIMARY KEY (kind)
);

-- Each UTC hour's failed attempts, grouped by kind and fingerprint.
CREATE TABLE job_error_groups_hourly (
    bucket_start_unix integer,
    kind              text,
    fingerprint       text,
    error_class       text NOT NULL,
    failures          integer NOT NULL,
    discarded         integer NOT NULL,
    first_run_id      text,
    last_run_id       text,
    sample_message    text NOT NULL,
    rolled_at         datetime NOT NULL,
    PRIMARY KEY (bucket_start_unix, kind, fingerprint)
);

-- Each queue's depth over time.
CREATE TABLE job_queue_samples (
    queue           text,
    sampled_at      datetime,
    ready           integer NOT NULL,
    scheduled_ahead integer NOT NULL,
    running         integer NOT NULL,
    paused          integer NOT NULL,
    oldest_ready_ms integer NOT NULL,
    PRIMARY KEY (queue, sampled_at)
);

-- One row per process lifetime of a registering Node.
CREATE TABLE job_nodes (
    id                 text,
    executor_id        text NOT NULL,
    host               text NOT NULL DEFAULT '',
    version            text NOT NULL DEFAULT '',
    commit_hash        text NOT NULL DEFAULT '',
    started_at         datetime NOT NULL,
    heartbeat_at       datetime NOT NULL,
    stopped_at         datetime,
    scheduler          numeric NOT NULL DEFAULT false,
    draining           numeric NOT NULL DEFAULT false,
    drain_requested_at datetime,
    runners            JSON NOT NULL DEFAULT '[]',
    kinds              JSON NOT NULL DEFAULT '[]',
    PRIMARY KEY (id)
);

-- The queues an operator paused or capped.
CREATE TABLE job_queues (
    queue           text,
    paused_at       datetime,
    paused_by_type  text NOT NULL DEFAULT '',
    paused_by_id    text NOT NULL DEFAULT '',
    paused_reason   text NOT NULL DEFAULT '',
    updated_at      datetime NOT NULL,
    max_concurrency integer,
    PRIMARY KEY (queue)
);

-- The lines a worker logged during an attempt.
CREATE TABLE job_run_logs (
    run_id    text,
    seq       integer,
    job_id    text NOT NULL,
    logged_at datetime NOT NULL,
    level     integer NOT NULL,
    message   text NOT NULL,
    attrs     JSON NOT NULL DEFAULT '{}',
    PRIMARY KEY (run_id, seq)
);
