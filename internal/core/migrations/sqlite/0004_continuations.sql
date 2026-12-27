-- go-flywheel schema, version 4, for SQLite: what runs after a job ends.
--
-- on_end lists the jobs to enqueue when the job ends, and on_children_end those to
-- enqueue when it and all of its children have ended. source_job_id is the job a job
-- was enqueued to follow.
ALTER TABLE jobs ADD COLUMN on_end JSON;
ALTER TABLE jobs ADD COLUMN on_children_end JSON;
ALTER TABLE jobs ADD COLUMN source_job_id text;

-- A kind in the published catalog has the on_end its worker declares. A database whose
-- first migration was cut short may not have the catalog yet.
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
    PRIMARY KEY (kind)
);
ALTER TABLE job_kinds ADD COLUMN on_end JSON;

-- From here on the file converts barrier_kind and barrier_spec, one continuation for
-- the end of a job's children, and drops them. These statements can run again on a
-- database that has the two columns again: each leaves alone what is converted.
-- Every process of the release before must have stopped.
--
-- A barrier's continuation was a child of its parent, under the key barrier:<parent>.
-- It follows the parent now, in whatever state it is, and is no child. This comes
-- first, so that one still waiting is no child to wait for below.
UPDATE jobs SET source_job_id = parent_job_id, parent_job_id = NULL, unique_key = NULL
WHERE unique_key = 'barrier:' || parent_job_id;

-- A barrier still waiting becomes a list of one, enqueued however the children end.
UPDATE jobs SET on_children_end = json_object('next', json_array(
    json_set(COALESCE(barrier_spec, '{}'), '$.on', 'any', '$.kind', barrier_kind)))
WHERE barrier_kind IS NOT NULL;

-- Where the parent and its children have all ended, no end is left to enqueue it: the
-- parent was deleted when they did, or a child ended without looking at it. It is
-- enqueued here, as the group's first end.
UPDATE jobs AS parent SET on_children_end = json_set(parent.on_children_end, '$.ends', 1)
WHERE parent.barrier_kind IS NOT NULL AND parent.state IN ('succeeded', 'cancelled', 'discarded')
  AND NOT EXISTS (SELECT 1 FROM jobs AS child WHERE child.parent_job_id = parent.id
      AND child.state NOT IN ('succeeded', 'cancelled', 'discarded') AND child.deleted_at IS NULL);

-- Its id is a UUIDv7, the time in milliseconds and random bits, and its times are UTC,
-- in the format every time is stored in: a fraction without trailing zeros.
INSERT INTO jobs (id, created_at, updated_at, metadata, kind, queue, args, priority, state, max_attempts, timeout_ms,
    scheduled_at, executor_class, tags, source_job_id)
SELECT substr(ms, 1, 8) || '-' || substr(ms, 9, 4) || '-7' || substr(rnd, 1, 3) || '-'
        || substr('89ab', 1 + abs(random() % 4), 1) || substr(rnd, 4, 3) || '-' || substr(rnd, 7, 12),
    now, now,
    json_patch('{}', json_object('request_id', json_extract(metadata, '$.request_id'),
        'traceparent', json_extract(metadata, '$.traceparent'), 'tracestate', json_extract(metadata, '$.tracestate'),
        'flywheel_ended', json_object('ends', 1))),
    kind,
    COALESCE(NULLIF(json_extract(spec, '$.queue'), ''), queue),
    CASE WHEN json_type(spec, '$.args') IS NULL THEN args
        WHEN json_type(spec, '$.args') IN ('true', 'false') THEN json_type(spec, '$.args')
        ELSE json_quote(json_extract(spec, '$.args')) END,
    COALESCE(NULLIF(json_extract(spec, '$.priority'), 0), priority),
    'available',
    COALESCE(NULLIF(json_extract(spec, '$.max_attempts'), 0), 25),
    NULLIF(json_extract(spec, '$.timeout_ms'), 0),
    now,
    COALESCE(NULLIF(json_extract(spec, '$.executor_class'), ''), executor_class),
    COALESCE(json_extract(spec, '$.tags'), '[]'),
    id
FROM (
    SELECT id, metadata, barrier_kind AS kind, COALESCE(barrier_spec, '{}') AS spec, queue, args, priority, executor_class,
        printf('%012x', CAST((julianday('now') - 2440587.5) * 86400000 AS INTEGER)) AS ms,
        lower(hex(randomblob(9))) AS rnd,
        rtrim(rtrim(strftime('%Y-%m-%d %H:%M:%f', 'now'), '0'), '.') || '+00:00' AS now
    FROM jobs
    WHERE barrier_kind IS NOT NULL AND json_extract(on_children_end, '$.ends') IS NOT NULL
) AS parent;

-- Each of these jobs finds what it follows in its metadata, under flywheel_ended: the
-- parent as it is now. One that was retried since is live again, so it ended before,
-- when the continuation was enqueued. Of one that is gone, only the id is left. A time
-- is copied as it is stored, which an earlier release may have done in another zone.
UPDATE jobs AS follower SET metadata = json_set(follower.metadata, '$.flywheel_ended', json_patch(
    COALESCE(json_extract(follower.metadata, '$.flywheel_ended'), '{}'),
    (SELECT json_object(
        'job_id', follower.source_job_id, 'kind', p.kind, 'queue', p.queue, 'attempt', p.attempt,
        'state', CASE WHEN p.finished THEN p.state WHEN p.id IS NOT NULL THEN 'succeeded' END,
        'ended_at', CASE WHEN p.finished THEN p.finalized_at WHEN p.id IS NOT NULL THEN follower.created_at END,
        'reason', CASE WHEN p.id IS NULL THEN NULL WHEN NOT p.finished THEN 'succeeded' WHEN p.state <> 'discarded' THEN p.state
            WHEN r.outcome = 'crashed' THEN 'crashed' ELSE 'failed' END,
        'run_id', CASE WHEN p.finished THEN r.id END,
        'error_class', CASE WHEN p.finished THEN r.error_class END,
        'error', CASE WHEN p.finished THEN substr(r.error_message, 1, 512) END,
        'children', json((SELECT json_group_object(state, n) FROM (
            SELECT child.state AS state, count(*) AS n FROM jobs AS child
            WHERE child.parent_job_id = follower.source_job_id AND child.deleted_at IS NULL GROUP BY child.state) AS counted)))
    FROM (SELECT 1) AS one
    LEFT JOIN (SELECT jobs.*, state IN ('succeeded', 'cancelled', 'discarded') AS finished FROM jobs) AS p
        ON p.id = follower.source_job_id
    LEFT JOIN job_runs AS r ON r.job_id = p.id AND r.attempt = p.attempt)))
WHERE follower.source_job_id IS NOT NULL AND json_extract(follower.metadata, '$.flywheel_ended.job_id') IS NULL;

-- The columns are converted above, and no process that reads them runs any more.
ALTER TABLE jobs DROP COLUMN barrier_kind;
ALTER TABLE jobs DROP COLUMN barrier_spec;
