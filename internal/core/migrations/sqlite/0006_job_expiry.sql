-- go-flywheel schema, version 6, for SQLite: when a job expires.
--
-- expires_at is when a job stops being worth starting: no attempt starts at or after
-- it, and a job that still waits then ends in the state expired. NULL is no expiry,
-- which is right for every job stored before the column.
ALTER TABLE jobs ADD COLUMN expires_at datetime;

-- expires_in_ms is the expiry a kind gives its jobs, in milliseconds after they are due,
-- and NULL for a kind that gives none. A database may not have the catalog: Migrate puts
-- back a table that was dropped, but only after the files. So it is created here, as it
-- is after 0004_continuations.sql.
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
    PRIMARY KEY (kind)
);
ALTER TABLE job_kinds ADD COLUMN expires_in_ms integer;
