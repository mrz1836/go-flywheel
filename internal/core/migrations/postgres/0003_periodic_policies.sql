-- go-flywheel schema, version 3, for PostgreSQL: per-schedule overlap and
-- catch-up policies.
--
-- overlap_policy is what a schedule does with a bucket that comes due while an
-- earlier fire is still live ('allow' or 'skip'), catch_up_policy which missed
-- buckets it fires when it is next due ('missed', 'latest' or 'none'), and
-- max_catch_up the most buckets 'missed' replays, zero for the Scheduler's
-- BackfillCap. Each default is the behavior every schedule had before the
-- columns existed, so a schedule written before them fires exactly as it did.
ALTER TABLE job_periodics ADD COLUMN overlap_policy text NOT NULL DEFAULT 'allow';
ALTER TABLE job_periodics ADD COLUMN catch_up_policy text NOT NULL DEFAULT 'missed';
ALTER TABLE job_periodics ADD COLUMN max_catch_up bigint NOT NULL DEFAULT 0;
