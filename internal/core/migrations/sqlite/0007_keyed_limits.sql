-- go-flywheel schema, version 7, for SQLite: limits per key, and the jobs they hold.
--
-- limit_name and limit_key are the limit a job is under, and whose budget of it the job
-- counts against: an empty key is one budget for the whole name. A job under no limit has
-- NULL for a name, which is right for every job stored before the columns, and its key says
-- nothing.
--
-- A job in the state held is live and kept out of the claim. hold_reason says why, due or
-- limit, hold_until when the runtime looks at it again by itself, NULL for when it doesn't,
-- and held_at when the hold began. All three are NULL in every other state.
ALTER TABLE jobs ADD COLUMN limit_name text;
ALTER TABLE jobs ADD COLUMN limit_key text NOT NULL DEFAULT '';
ALTER TABLE jobs ADD COLUMN hold_reason text;
ALTER TABLE jobs ADD COLUMN hold_until datetime;
ALTER TABLE jobs ADD COLUMN held_at datetime;

-- limit_name is the limit a kind puts its jobs under, and NULL for a kind that names none.
-- A database may not have the catalog: Migrate puts back a table that was dropped, but only
-- after the files. So it is created here, as it is after 0006_job_expiry.sql.
CREATE TABLE IF NOT EXISTS job_kinds (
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
    on_end             JSON,
    expires_in_ms      integer,
    PRIMARY KEY (kind)
);
ALTER TABLE job_kinds ADD COLUMN limit_name text;

-- held counts a queue's held jobs, as the columns beside it count the other live ones. Zero
-- is right for every sample stored before it. This table may be missing too, and is created
-- as the first file does.
CREATE TABLE IF NOT EXISTS job_queue_samples (
    queue           text,
    sampled_at      datetime,
    ready           integer NOT NULL,
    scheduled_ahead integer NOT NULL,
    running         integer NOT NULL,
    paused          integer NOT NULL,
    oldest_ready_ms integer NOT NULL,
    PRIMARY KEY (queue, sampled_at)
);
ALTER TABLE job_queue_samples ADD COLUMN held integer NOT NULL DEFAULT 0;

-- runtime_version is the release of go-flywheel that a node runs, which the node writes. It is
-- empty for a node of a release from before the column. This table may be missing too, and is
-- created as the first file does.
CREATE TABLE IF NOT EXISTS job_nodes (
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
ALTER TABLE job_nodes ADD COLUMN runtime_version text NOT NULL DEFAULT '';

-- The rules: how many jobs of one key may run at once, and how many may start in each
-- interval. source is declared, by a deploy, or override, by an operator. limit_key is the
-- key whose rule it is alone, and empty for the one of every other key. Zero is no cap and no
-- rate.
CREATE TABLE job_limits (
    name           text,
    source         text,
    limit_key      text,
    max_concurrent integer NOT NULL DEFAULT 0,
    rate           integer NOT NULL DEFAULT 0,
    interval_ms    integer NOT NULL DEFAULT 0,
    burst          integer NOT NULL DEFAULT 0,
    updated_at     datetime NOT NULL,
    PRIMARY KEY (name, source, limit_key)
);

-- One row for each key in use. next_at is when the key's next start may happen, and wake_at
-- when the runtime should look at the key again. used_from is always NULL here. Only
-- PostgreSQL uses it, where the count of a key's places would meet the entries of jobs that
-- have ended, and begins there instead. It is in this table so that both databases have the
-- same columns.
CREATE TABLE job_keys (
    name       text,
    key        text,
    next_at    datetime,
    wake_at    datetime,
    used_from  datetime,
    updated_at datetime NOT NULL,
    PRIMARY KEY (name, key)
);

-- A row has the runtime look at the keys under which a transaction has made room, and commits
-- with it. scope is key, for the one key called name and key, limit, for every key of the limit
-- name that has jobs held for it, or queue, for every key that has such jobs on queue. Of those
-- two, name and key are how far the runtime has come, and it is to begin where key is NULL. Once
-- it has looked at them it deletes the row. wake_at is for PostgreSQL, where it looks twice.
-- Nothing but the id is unique, so nobody who writes a row waits for anybody.
CREATE TABLE job_key_nudges (
    id      integer,
    scope   text NOT NULL,
    name    text NOT NULL DEFAULT '',
    key     text,
    queue   text NOT NULL DEFAULT '',
    wake_at datetime,
    PRIMARY KEY (id)
);

-- The limits do the work of the limiter that two tables of the first file are for, limiter_buckets
-- and limiter_holds. Nothing of this release reads them, and both stay: a process of an older
-- release that still runs counts in them, and without them it would hold nothing back. A later
-- release drops them.
