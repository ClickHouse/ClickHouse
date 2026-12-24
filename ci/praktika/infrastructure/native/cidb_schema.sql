-- Praktika CI DB schema. Re-applied on every boot of cidb instances by the
-- bootstrap systemd unit (see user_data_cidb.sh). All statements must be
-- idempotent (CREATE ... IF NOT EXISTS / ON CLUSTER if added later).

CREATE DATABASE IF NOT EXISTS default;

-- `checks`: the LEGACY schema, written by the result_export `legacy_cidb`
-- backend (GitHub-Actions-era column names, legacy check_status strings). The
-- JSON column is `attributes` (the key the exporter emits) — the old `extensions`
-- name silently dropped the data. These CREATEs are IF NOT EXISTS, so to apply
-- the new layout to a live cluster just drop the stale table and re-run the
-- bootstrap (old data is disposable):
--   DROP TABLE IF EXISTS default.checks;   -- then: systemctl restart cidb-bootstrap
CREATE TABLE IF NOT EXISTS default.checks
(
    `pull_request_number` UInt32,
    `commit_sha` LowCardinality(String),
    `check_name` LowCardinality(String),
    `check_status` LowCardinality(String),
    `check_duration_ms` UInt64,
    `check_start_time` DateTime,
    `test_name` LowCardinality(String),
    `test_status` LowCardinality(String),
    `test_duration_ms` UInt64,
    `report_url` String,
    `pull_request_url` String,
    `commit_url` String,
    `task_url` String,
    `base_ref` String,
    `base_repo` String,
    `head_ref` String,
    `head_repo` String,
    `test_context_raw` String,
    `instance_type` LowCardinality(String),
    `instance_id` String,
    `workflow_name` LowCardinality(String),
    `attributes` JSON
)
-- Keeper path uses {shard}/{database}/{table} (not {uuid}) because the
-- {uuid} macro requires ON CLUSTER or the Replicated database engine in
-- recent ClickHouse versions; see UNKNOWN_TABLE/BAD_ARGUMENTS error from
-- 26.x. {database}/{table} are auto-set per-table and stable across recreates.
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
ORDER BY check_start_time
SETTINGS index_granularity = 8192;

-- `praktika_checks`: the refined result_export schema (ResultRecord) — praktika-
-- native vocabulary (job/stage/test), native status strings, run_attempt a
-- column, change_url merging pr/commit url, attributes last. Written by the
-- `cidb` (new internal) and `external_cidb` backends. The external DB uses the
-- same shape (docs/result-export.md).
CREATE TABLE IF NOT EXISTS default.praktika_checks
(
    `pr_number` UInt32,
    `sha` LowCardinality(String),
    `workflow_name` LowCardinality(String),
    `run_attempt` UInt32,
    `job_name` LowCardinality(String),
    `stage_name` LowCardinality(String),
    `test_name` LowCardinality(String),
    `job_status` LowCardinality(String),
    `test_status` LowCardinality(String),
    `job_duration_ms` UInt64,
    `test_duration_ms` UInt64,
    `started_at` DateTime,
    `failure_fingerprint` String,
    `raw_text` String,
    `report_url` String,
    `run_url` String,
    `change_url` String,
    `base_ref` String,
    `base_repo` String,
    `head_ref` String,
    `head_repo` String,
    `instance_type` LowCardinality(String),
    `instance_id` String,
    `attributes` JSON
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
ORDER BY (started_at, job_name)
SETTINGS index_granularity = 8192;

-- Component logs (runners, orchestrators, proxies) for the `cidb` LogExport
-- destination — the same rows the S3-Parquet destination writes, so logs are
-- queryable next to `checks` and grep-able by instance_id. One row per log line.
CREATE TABLE IF NOT EXISTS default.component_logs
(
    `ts` DateTime64(3, 'UTC'),
    `component` LowCardinality(String),
    `instance_id` String,
    `source` LowCardinality(String),
    `level` LowCardinality(String),
    `message` String,
    `fields` String
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/{database}/{table}', '{replica}')
ORDER BY (component, instance_id, ts)
TTL toDateTime(ts) + INTERVAL 90 DAY DELETE
SETTINGS index_granularity = 8192;
