-- The tables a release before the stats tables installed, frozen: the CREATE TABLE
-- statements GORM's AutoMigrate (gorm.io/gorm v1.31.2, github.com/glebarez/sqlite
-- v1.11.0) emitted for jobRow, legacyJobRunRow, legacyJobPeriodicRow,
-- legacyLimiterBucketRow and limiterHoldRow at commit e36594b, one per line,
-- unedited: SQLite stores each table's text as written. installLegacySchema loads
-- them; its indexes come from IndexSet.

CREATE TABLE `jobs` (`id` text,`created_at` datetime NOT NULL,`updated_at` datetime NOT NULL,`metadata` JSON NOT NULL DEFAULT '{}',`kind` text NOT NULL,`queue` text NOT NULL DEFAULT "default",`args` JSON NOT NULL,`priority` integer NOT NULL DEFAULT 100,`state` text NOT NULL DEFAULT "available",`attempt` integer NOT NULL DEFAULT 0,`max_attempts` integer NOT NULL DEFAULT 25,`timeout_ms` integer,`scheduled_at` datetime NOT NULL,`leased_until` datetime,`lease_token` text,`unique_key` text,`unique_active_key` text,`parent_job_id` text,`executor_class` text NOT NULL DEFAULT "",`finalized_at` datetime,`barrier_kind` text,`barrier_spec` JSON,`tags` JSON NOT NULL DEFAULT '[]',`deleted_at` datetime,PRIMARY KEY (`id`));
CREATE TABLE `job_runs` (`id` text,`job_id` text NOT NULL,`attempt` integer NOT NULL,`executor_class` text NOT NULL DEFAULT "",`executor_id` text NOT NULL,`started_at` datetime NOT NULL,`finished_at` datetime,`outcome` text NOT NULL,`error_class` text,`error_message` text,`error_payload` JSON,`output` JSON,`duration_ms` integer,`cost_micros` integer,`enqueued_children` integer NOT NULL DEFAULT 0,`created_at` datetime NOT NULL,PRIMARY KEY (`id`));
CREATE TABLE `job_periodics` (`id` text,`slug` text NOT NULL,`kind` text NOT NULL,`args_template` JSON NOT NULL DEFAULT '{}',`queue` text NOT NULL DEFAULT "periodic",`cron_expr` text,`interval_seconds` integer,`next_run_at` datetime NOT NULL,`last_enqueued_at` datetime,`is_active` numeric NOT NULL DEFAULT true,`created_at` datetime NOT NULL,`updated_at` datetime NOT NULL,PRIMARY KEY (`id`));
CREATE TABLE `limiter_buckets` (`resource` text,`tokens` integer NOT NULL,`refilled_at` datetime NOT NULL,`updated_at` datetime NOT NULL,PRIMARY KEY (`resource`));
CREATE TABLE `limiter_holds` (`token` text,`resource` text NOT NULL,`n` integer NOT NULL,`expires_at` datetime NOT NULL,PRIMARY KEY (`token`));
