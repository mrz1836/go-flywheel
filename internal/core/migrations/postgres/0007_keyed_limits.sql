-- go-flywheel schema, version 7, for PostgreSQL: limits per key, and the jobs they hold.
--
-- limit_name and limit_key are the limit a job is under, and whose budget of it the job
-- counts against: an empty key is one budget for the whole name. A job under no limit has
-- NULL for a name, which is right for every job stored before the columns, and its key says
-- nothing. Names and keys have the collation C here and below, which is the order the
-- runtime locks keys in, whatever the database's own is.
--
-- A job in the state held is live and kept out of the claim. hold_reason says why, due or
-- limit, hold_until when the runtime looks at it again by itself, NULL for when it doesn't,
-- and held_at when the hold began. All three are NULL in every other state.
ALTER TABLE jobs ADD COLUMN limit_name text COLLATE "C";
ALTER TABLE jobs ADD COLUMN limit_key text COLLATE "C" NOT NULL DEFAULT '';
ALTER TABLE jobs ADD COLUMN hold_reason text;
ALTER TABLE jobs ADD COLUMN hold_until timestamptz;
ALTER TABLE jobs ADD COLUMN held_at timestamptz;

-- limit_name is the limit a kind puts its jobs under, and NULL for a kind that names none.
-- held counts a queue's held jobs, as the columns beside it count the other live ones, and
-- zero is right for every sample stored before it. A database may not have the tables:
-- Migrate puts back one that was dropped, but only after the files, and then with its column.
ALTER TABLE IF EXISTS job_kinds ADD COLUMN limit_name text COLLATE "C";
ALTER TABLE IF EXISTS job_queue_samples ADD COLUMN held bigint NOT NULL DEFAULT 0;

-- runtime_version is the release of go-flywheel that a node runs, which the node writes. It is
-- empty for a node of a release from before the column.
ALTER TABLE IF EXISTS job_nodes ADD COLUMN runtime_version text NOT NULL DEFAULT '';

-- The rules: how many jobs of one key may run at once, and how many may start in each
-- interval. source is declared, by a deploy, or override, by an operator. limit_key is the
-- key whose rule it is alone, and empty for the one of every other key. Zero is no cap and no
-- rate.
CREATE TABLE job_limits (
    name           text COLLATE "C",
    source         text COLLATE "C",
    limit_key      text COLLATE "C",
    max_concurrent bigint NOT NULL DEFAULT 0,
    rate           bigint NOT NULL DEFAULT 0,
    interval_ms    bigint NOT NULL DEFAULT 0,
    burst          bigint NOT NULL DEFAULT 0,
    updated_at     timestamptz NOT NULL,
    PRIMARY KEY (name, source, limit_key)
);

-- One row for each key in use, which is the key's lock. next_at is when the key's next start
-- may happen, and wake_at when the runtime should look at the key again. No job that uses a
-- place of the key is due before used_from, so a count of the places begins there.
CREATE TABLE job_keys (
    name       text COLLATE "C",
    key        text COLLATE "C",
    next_at    timestamptz,
    wake_at    timestamptz,
    used_from  timestamptz,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (name, key)
);

-- A row has the runtime look at the keys under which a transaction has made room, and commits
-- with it. scope is key, for the one key called name and key, limit, for every key of the limit
-- name that has jobs held for it, or queue, for every key that has such jobs on queue. Of those
-- two, name and key are how far the runtime has come, and it is to begin where key is NULL. It
-- looks at them twice, the second time at wake_at, and then deletes the row.
-- Nothing but the id is unique, so nobody who writes a row waits for anybody.
CREATE TABLE job_key_nudges (
    id      uuid DEFAULT uuidv7(),
    scope   text COLLATE "C" NOT NULL,
    name    text COLLATE "C" NOT NULL DEFAULT '',
    key     text COLLATE "C",
    queue   text NOT NULL DEFAULT '',
    wake_at timestamptz,
    PRIMARY KEY (id)
);

-- The limits do the work of the limiter that two tables of the first file are for, limiter_buckets
-- and limiter_holds. Nothing of this release reads them, and both stay: a process of an older
-- release that still runs counts in them, and without them it would hold nothing back. A later
-- release drops them.
