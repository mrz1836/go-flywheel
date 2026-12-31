-- go-flywheel schema, version 6, for PostgreSQL: when a job expires.
--
-- expires_at is when a job stops being worth starting: no attempt starts at or after
-- it, and a job that still waits then ends in the state expired. NULL is no expiry,
-- which is right for every job stored before the column.
ALTER TABLE jobs ADD COLUMN expires_at timestamptz;

-- expires_in_ms is the expiry a kind gives its jobs, in milliseconds after they are due,
-- and NULL for a kind that gives none. A database may not have the catalog: Migrate puts
-- back a table that was dropped, but only after the files, and then with this column.
ALTER TABLE IF EXISTS job_kinds ADD COLUMN expires_in_ms bigint;
