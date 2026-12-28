-- go-flywheel schema, version 5, for SQLite: the attempts a shutdown interrupted.
--
-- interrupted counts the attempts of the hour whose outcome is interrupted, as
-- the columns beside it count the other outcomes. Zero is right for every hour
-- stored before it: no release without the column recorded that outcome. A
-- database whose first migration was cut short may not have the table yet, so it
-- is created here, as the first file does.
CREATE TABLE IF NOT EXISTS job_stats_hourly (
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
ALTER TABLE job_stats_hourly ADD COLUMN interrupted integer NOT NULL DEFAULT 0;
