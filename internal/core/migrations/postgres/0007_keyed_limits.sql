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

-- The rules: how many jobs of one key may run at once, and how many may start in each
-- interval. source is declared, by a deploy, or override, by an operator. scope is all,
-- with an empty limit_key, or key, for a rule of that key alone. Zero is no cap and no rate.
CREATE TABLE job_limits (
    name           text COLLATE "C",
    source         text COLLATE "C",
    scope          text COLLATE "C",
    limit_key      text COLLATE "C",
    max_concurrent bigint NOT NULL DEFAULT 0,
    rate           bigint NOT NULL DEFAULT 0,
    interval_ms    bigint NOT NULL DEFAULT 0,
    burst          bigint NOT NULL DEFAULT 0,
    updated_at     timestamptz NOT NULL,
    PRIMARY KEY (name, source, scope, limit_key)
);

-- One row for each key in use, which is the key's lock. scope is limit. next_at is when the
-- key's next start may happen, and wake_at when the runtime should look at the key again. No
-- job that uses a slot of the key is due before used_from, so a count of the slots begins
-- there.
CREATE TABLE job_keys (
    scope      text COLLATE "C",
    name       text COLLATE "C",
    key        text COLLATE "C",
    next_at    timestamptz,
    wake_at    timestamptz,
    used_from  timestamptz,
    updated_at timestamptz NOT NULL,
    PRIMARY KEY (scope, name, key)
);

-- A row has the runtime look at a key. It is written by a transaction that has made room under
-- the key and may not lock it: one of the application's, which stays open for as long as that
-- likes. The next look takes the row with it. A key may have any number of them, and nothing
-- but the id is unique, so nobody who writes one waits for anybody.
CREATE TABLE job_key_nudges (
    id   uuid DEFAULT uuidv7(),
    name text COLLATE "C" NOT NULL,
    key  text COLLATE "C" NOT NULL,
    PRIMARY KEY (id)
);
