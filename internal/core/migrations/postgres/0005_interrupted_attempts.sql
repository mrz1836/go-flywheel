-- go-flywheel schema, version 5, for PostgreSQL: the attempts a shutdown
-- interrupted.
--
-- interrupted counts the attempts of the hour whose outcome is interrupted, as
-- the columns beside it count the other outcomes. Zero is right for every hour
-- stored before it: no release without the column recorded that outcome. A
-- database whose first migration was cut short may not have the table yet.
ALTER TABLE IF EXISTS job_stats_hourly ADD COLUMN interrupted bigint NOT NULL DEFAULT 0;
