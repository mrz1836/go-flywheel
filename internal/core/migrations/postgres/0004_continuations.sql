-- go-flywheel schema, version 4, for PostgreSQL: what runs after a job ends.
--
-- on_end lists the jobs to enqueue when the job ends, and on_children_end those to
-- enqueue when it and all of its children have ended. source_job_id is the job a job
-- was enqueued to follow.
ALTER TABLE jobs ADD COLUMN on_end jsonb;
ALTER TABLE jobs ADD COLUMN on_children_end jsonb;
ALTER TABLE jobs ADD COLUMN source_job_id text;

-- A kind in the published catalog has the on_end its worker declares. A database whose
-- first migration was cut short may not have the catalog yet.
ALTER TABLE IF EXISTS job_kinds ADD COLUMN on_end jsonb;

-- From here on the file converts barrier_kind and barrier_spec, one continuation for
-- the end of a job's children, and drops them. These statements can run again on a
-- database that has the two columns again: each leaves alone what is converted.
-- Every process of the release before must have stopped.
--
-- A barrier's continuation was a child of its parent, under the key barrier:<parent>.
-- It follows the parent now, in whatever state it is, and is no child. This comes
-- first, so that one still waiting is no child to wait for below.
UPDATE jobs SET source_job_id = parent_job_id, parent_job_id = NULL, unique_key = NULL
WHERE unique_key = 'barrier:' || parent_job_id::text;

-- A barrier still waiting becomes a list of one, enqueued however the children end.
UPDATE jobs SET on_children_end = jsonb_build_object('next', jsonb_build_array(
    COALESCE(barrier_spec, '{}') || jsonb_build_object('on', 'any', 'kind', barrier_kind)))
WHERE barrier_kind IS NOT NULL;

-- Where the parent and its children have all ended, no end is left to enqueue it: the
-- parent was deleted when they did, or two children ended without seeing each other.
-- It is enqueued here, as the group's first end.
UPDATE jobs AS parent SET on_children_end = parent.on_children_end || '{"ends": 1}'
WHERE parent.barrier_kind IS NOT NULL AND parent.state IN ('succeeded', 'cancelled', 'discarded')
  AND NOT EXISTS (SELECT 1 FROM jobs AS child WHERE child.parent_job_id::text = parent.id::text
      AND child.state NOT IN ('succeeded', 'cancelled', 'discarded') AND child.deleted_at IS NULL);

INSERT INTO jobs (id, created_at, updated_at, metadata, kind, queue, args, priority, state, max_attempts, timeout_ms,
    scheduled_at, executor_class, tags, source_job_id)
SELECT uuidv7(), now(), now(),
    jsonb_strip_nulls(jsonb_build_object('request_id', parent.metadata -> 'request_id',
        'traceparent', parent.metadata -> 'traceparent', 'tracestate', parent.metadata -> 'tracestate'))
        || '{"flywheel_ended": {"ends": 1}}',
    parent.barrier_kind,
    COALESCE(NULLIF(parent.barrier_spec ->> 'queue', ''), parent.queue),
    COALESCE(parent.barrier_spec -> 'args', parent.args),
    COALESCE(NULLIF((parent.barrier_spec ->> 'priority')::bigint, 0), parent.priority),
    'available',
    COALESCE(NULLIF((parent.barrier_spec ->> 'max_attempts')::bigint, 0), 25),
    NULLIF((parent.barrier_spec ->> 'timeout_ms')::bigint, 0),
    now(),
    COALESCE(NULLIF(parent.barrier_spec ->> 'executor_class', ''), parent.executor_class),
    COALESCE(parent.barrier_spec -> 'tags', '[]'),
    parent.id
FROM jobs AS parent
WHERE parent.barrier_kind IS NOT NULL AND parent.on_children_end -> 'ends' IS NOT NULL;

-- Each of these jobs finds what it follows in its metadata, under flywheel_ended: the
-- parent as it is now. One that was retried since is live again, so it ended before,
-- when the continuation was enqueued. Of one that is gone, only the id is left.
UPDATE jobs AS follower SET metadata = jsonb_set(follower.metadata, '{flywheel_ended}',
    COALESCE(follower.metadata -> 'flywheel_ended', '{}') || followed.snapshot)
FROM (
    SELECT f.id, jsonb_strip_nulls(jsonb_build_object(
        'job_id', f.source_job_id::text, 'kind', p.kind, 'queue', p.queue, 'attempt', p.attempt,
        'state', CASE WHEN p.finished THEN p.state WHEN p.id IS NOT NULL THEN 'succeeded' END,
        'ended_at', CASE WHEN p.finished THEN p.finalized_at WHEN p.id IS NOT NULL THEN f.created_at END,
        'reason', CASE WHEN p.id IS NULL THEN NULL WHEN NOT p.finished THEN 'succeeded' WHEN p.state <> 'discarded' THEN p.state
            WHEN r.outcome = 'crashed' THEN 'crashed' ELSE 'failed' END,
        'run_id', CASE WHEN p.finished THEN r.id::text END,
        'error_class', CASE WHEN p.finished THEN r.error_class END,
        'error', CASE WHEN p.finished THEN left(r.error_message, 512) END))
        || jsonb_build_object('children', COALESCE(c.counts, '{}')) AS snapshot
    FROM jobs AS f
    LEFT JOIN (SELECT jobs.*, state IN ('succeeded', 'cancelled', 'discarded') AS finished FROM jobs) AS p
        ON p.id::text = f.source_job_id::text
    LEFT JOIN job_runs AS r ON r.job_id = p.id AND r.attempt = p.attempt
    LEFT JOIN (
        SELECT parent, jsonb_object_agg(state, n) AS counts FROM (
            SELECT parent_job_id::text AS parent, state, count(*) AS n FROM jobs
            WHERE parent_job_id IS NOT NULL AND deleted_at IS NULL GROUP BY 1, 2) AS counted
        GROUP BY parent) AS c ON c.parent = f.source_job_id::text
    WHERE f.source_job_id IS NOT NULL AND f.metadata #> '{flywheel_ended,job_id}' IS NULL
) AS followed
WHERE follower.id = followed.id;

-- The columns are converted above, and no process that reads them runs any more.
-- squawk-ignore ban-drop-column
ALTER TABLE jobs DROP COLUMN barrier_kind;
-- squawk-ignore ban-drop-column
ALTER TABLE jobs DROP COLUMN barrier_spec;
