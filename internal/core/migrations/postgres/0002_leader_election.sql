-- go-flywheel schema, version 2, for PostgreSQL: the scheduler's leader
-- election.
--
-- One row per election, named by name ('scheduler'). The Scheduler that holds
-- an unexpired lease leads; the others stand by. fence grows by one each time
-- the lease passes to another holder, and every transaction a leader begins
-- checks it first, so a deposed leader cannot finish a pass after a takeover.
-- executor_id is the holder's host:pid, as job_runs records it.
CREATE TABLE job_leaders (
    name        text,
    holder      text NOT NULL,
    executor_id text NOT NULL,
    fence       bigint NOT NULL,
    acquired_at timestamptz NOT NULL,
    renewed_at  timestamptz NOT NULL,
    expires_at  timestamptz NOT NULL,
    PRIMARY KEY (name)
);
