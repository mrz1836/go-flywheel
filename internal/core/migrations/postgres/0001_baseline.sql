-- go-flywheel schema, version 1, for PostgreSQL: the runtime's fifteen tables.
--
-- Migrate applies each numbered file once, in a transaction, and records it in
-- job_schema_migrations with the SHA-256 of its bytes. A released file never
-- changes: a schema change is a new file, under the same name for SQLite.
-- Indexes and storage parameters are not in these files: Migrate applies them
-- afterwards, from IndexSet and StorageParameterSet.

-- One row per job, from enqueue to its final state. deleted_at is a host's
-- soft delete.
CREATE TABLE jobs (
    id                text,
    created_at        timestamptz NOT NULL,
    updated_at        timestamptz NOT NULL,
    metadata          jsonb NOT NULL DEFAULT '{}',
    kind              text NOT NULL,
    queue             text NOT NULL DEFAULT 'default',
    args              jsonb NOT NULL,
    priority          bigint NOT NULL DEFAULT 100,
    state             text NOT NULL DEFAULT 'available',
    attempt           bigint NOT NULL DEFAULT 0,
    max_attempts      bigint NOT NULL DEFAULT 25,
    timeout_ms        bigint,
    scheduled_at      timestamptz NOT NULL,
    leased_until      timestamptz,
    lease_token       text,
    unique_key        text,
    unique_active_key text,
    parent_job_id     text,
    executor_class    text NOT NULL DEFAULT '',
    finalized_at      timestamptz,
    barrier_kind      text,
    barrier_spec      jsonb,
    tags              jsonb NOT NULL DEFAULT '[]',
    deleted_at        timestamptz,
    PRIMARY KEY (id)
);

-- One row per attempt: inserted before the worker runs, updated when it
-- finishes.
CREATE TABLE job_runs (
    id                text,
    job_id            text NOT NULL,
    attempt           bigint NOT NULL,
    kind              text NOT NULL DEFAULT '',
    queue             text NOT NULL DEFAULT '',
    executor_class    text NOT NULL DEFAULT '',
    executor_id       text NOT NULL,
    started_at        timestamptz NOT NULL,
    finished_at       timestamptz,
    outcome           text NOT NULL,
    error_class       text,
    error_message     text,
    error_payload     jsonb,
    output            jsonb,
    duration_ms       bigint,
    queue_wait_ms     bigint,
    cost_micros       bigint,
    enqueued_children bigint NOT NULL DEFAULT 0,
    error_fingerprint text,
    job_state         text,
    superseded        boolean NOT NULL DEFAULT false,
    progress          jsonb,
    progress_at       timestamptz,
    created_at        timestamptz NOT NULL,
    PRIMARY KEY (id)
);

-- The periodic schedules.
CREATE TABLE job_periodics (
    id               text,
    slug             text NOT NULL,
    kind             text NOT NULL,
    args_template    jsonb NOT NULL DEFAULT '{}',
    queue            text NOT NULL DEFAULT 'periodic',
    cron_expr        text,
    interval_seconds bigint,
    next_run_at      timestamptz NOT NULL,
    last_enqueued_at timestamptz,
    is_active        boolean NOT NULL DEFAULT true,
    source           text NOT NULL DEFAULT '',
    paused_at        timestamptz,
    paused_by_type   text NOT NULL DEFAULT '',
    paused_by_id     text NOT NULL DEFAULT '',
    paused_reason    text NOT NULL DEFAULT '',
    recent_jobs      jsonb NOT NULL DEFAULT '[]',
    created_at       timestamptz NOT NULL,
    updated_at       timestamptz NOT NULL,
    PRIMARY KEY (id)
);

-- The database limiter's rate reservoirs, one per resource.
CREATE TABLE limiter_buckets (
    resource                text,
    tokens                  bigint NOT NULL,
    refilled_at             timestamptz NOT NULL,
    updated_at              timestamptz NOT NULL,
    max_concurrent_override bigint,
    rate_override           bigint,
    burst_override          bigint,
    PRIMARY KEY (resource)
);

-- The database limiter's concurrency grants.
CREATE TABLE limiter_holds (
    token      text,
    resource   text NOT NULL,
    n          bigint NOT NULL,
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (token)
);

-- The finish log: one entry per finished run, keyed by when it finished.
CREATE TABLE job_run_finishes (
    finished_at timestamptz,
    run_id      text,
    PRIMARY KEY (finished_at, run_id)
);

-- The stats rollup: each UTC hour's runs, per kind and queue.
CREATE TABLE job_stats_hourly (
    bucket_start_unix bigint,
    kind              text,
    queue             text,
    attempts          bigint NOT NULL,
    success           bigint NOT NULL,
    error             bigint NOT NULL,
    timeout           bigint NOT NULL,
    snooze            bigint NOT NULL,
    cancelled         bigint NOT NULL,
    crashed           bigint NOT NULL,
    superseded        bigint NOT NULL,
    discarded         bigint NOT NULL,
    enqueued          bigint NOT NULL DEFAULT 0,
    dur_count         bigint NOT NULL,
    dur_sum_ms        bigint NOT NULL,
    dur_max_ms        bigint NOT NULL,
    dur_p50_ms        bigint NOT NULL,
    dur_p95_ms        bigint NOT NULL,
    dur_p99_ms        bigint NOT NULL,
    dur_hist          jsonb NOT NULL,
    slowest_run_id    text,
    wait_count        bigint NOT NULL,
    wait_sum_ms       bigint NOT NULL,
    wait_max_ms       bigint NOT NULL,
    wait_p95_ms       bigint NOT NULL,
    wait_hist         jsonb NOT NULL,
    cost_micros_sum   bigint NOT NULL,
    hist_version      bigint NOT NULL,
    rolled_at         timestamptz NOT NULL,
    PRIMARY KEY (bucket_start_unix, kind, queue)
);

-- The hours the stats rollup covers: one row.
CREATE TABLE job_stats_progress (
    id                bigint,
    covered_from_unix bigint NOT NULL,
    covered_to_unix   bigint NOT NULL,
    retain_from_unix  bigint NOT NULL,
    version           bigint NOT NULL,
    updated_at        timestamptz NOT NULL,
    PRIMARY KEY (id)
);

-- The control history: who changed what, and why.
CREATE TABLE job_audit (
    id          text,
    created_at  timestamptz NOT NULL,
    target_type text NOT NULL,
    target_id   text NOT NULL,
    action      text NOT NULL,
    actor_type  text NOT NULL,
    actor_id    text NOT NULL DEFAULT '',
    reason      text NOT NULL DEFAULT '',
    source      text NOT NULL DEFAULT '',
    request_id  text NOT NULL DEFAULT '',
    details     jsonb NOT NULL DEFAULT '{}',
    PRIMARY KEY (id)
);

-- The published kind catalog.
CREATE TABLE job_kinds (
    kind               text,
    description        text NOT NULL DEFAULT '',
    args_schema        jsonb,
    example_args       jsonb,
    queue              text NOT NULL DEFAULT '',
    priority           bigint NOT NULL DEFAULT 0,
    max_attempts       bigint NOT NULL DEFAULT 0,
    timeout_ms         bigint,
    executor_class     text NOT NULL DEFAULT '',
    validates_args     boolean NOT NULL DEFAULT false,
    custom_backoff     boolean NOT NULL DEFAULT false,
    classifies_errors  boolean NOT NULL DEFAULT false,
    published_by       text NOT NULL DEFAULT '',
    first_published_at timestamptz NOT NULL,
    published_at       timestamptz NOT NULL,
    PRIMARY KEY (kind)
);

-- Each UTC hour's failed attempts, grouped by kind and fingerprint.
CREATE TABLE job_error_groups_hourly (
    bucket_start_unix bigint,
    kind              text,
    fingerprint       text,
    error_class       text NOT NULL,
    failures          bigint NOT NULL,
    discarded         bigint NOT NULL,
    first_run_id      text,
    last_run_id       text,
    sample_message    text NOT NULL,
    rolled_at         timestamptz NOT NULL,
    PRIMARY KEY (bucket_start_unix, kind, fingerprint)
);

-- Each queue's depth over time.
CREATE TABLE job_queue_samples (
    queue           text,
    sampled_at      timestamptz,
    ready           bigint NOT NULL,
    scheduled_ahead bigint NOT NULL,
    running         bigint NOT NULL,
    paused          bigint NOT NULL,
    oldest_ready_ms bigint NOT NULL,
    PRIMARY KEY (queue, sampled_at)
);

-- One row per process lifetime of a registering Node.
CREATE TABLE job_nodes (
    id                 text,
    executor_id        text NOT NULL,
    host               text NOT NULL DEFAULT '',
    version            text NOT NULL DEFAULT '',
    commit_hash        text NOT NULL DEFAULT '',
    started_at         timestamptz NOT NULL,
    heartbeat_at       timestamptz NOT NULL,
    stopped_at         timestamptz,
    scheduler          boolean NOT NULL DEFAULT false,
    draining           boolean NOT NULL DEFAULT false,
    drain_requested_at timestamptz,
    runners            jsonb NOT NULL DEFAULT '[]',
    kinds              jsonb NOT NULL DEFAULT '[]',
    PRIMARY KEY (id)
);

-- The queues an operator paused or capped.
CREATE TABLE job_queues (
    queue           text,
    paused_at       timestamptz,
    paused_by_type  text NOT NULL DEFAULT '',
    paused_by_id    text NOT NULL DEFAULT '',
    paused_reason   text NOT NULL DEFAULT '',
    updated_at      timestamptz NOT NULL,
    max_concurrency bigint,
    PRIMARY KEY (queue)
);

-- The lines a worker logged during an attempt.
CREATE TABLE job_run_logs (
    run_id    text,
    seq       bigint,
    job_id    text NOT NULL,
    logged_at timestamptz NOT NULL,
    level     bigint NOT NULL,
    message   text NOT NULL,
    attrs     jsonb NOT NULL DEFAULT '{}',
    PRIMARY KEY (run_id, seq)
);
