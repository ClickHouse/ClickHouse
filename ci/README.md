# ClickHouse CI System

This directory contains the CI (Continuous Integration) system for ClickHouse based on the `praktika` framework. The CI system is responsible for automated building, testing, and deployment of ClickHouse.

## Directory Structure

- `./ci/praktika/` - Core praktika module that provides generic CI functionality. This module is designed to be reusable and must not include any ClickHouse-specific logic.

- `./ci/workflows/` - Contains workflow definitions that praktika uses to orchestrate CI jobs. This is a special path that praktika recognizes automatically.

- `./ci/settings/` - Contains project-specific CI settings. This is another special path that praktika recognizes automatically. Settings defined here override default praktika's settings in ./ci/praktika/settings.py::_Settings

- `./ci/jobs/` - Contains individual job scripts that define the specific tasks to be executed.

- `./ci/docker/` - Contains Dockerfiles and related resources for building container images used in ClickHouse tests.

- `./ci/defs/` - Contains additional CI configuration files, including job configurations, Docker configurations, and other definitions.

## Runner metrics

`MasterCI` publishes the stripped agent at `https://builds.clickhouse.com/master/<platform>/clickhouse-metrics-agent`.
Use `amd64` for Linux x86_64, `aarch64` for Linux ARM64 and `macos-aarch64` for Apple silicon.

Before enabling collection, run the following once as an administrator on the **CI Logs** writer.
The table definition comes from `clickhouse-metrics-agent --table default.runner_metrics --print-schema`.

```sql
CREATE TABLE default.runner_metrics
(
    event_date Date MATERIALIZED toDate(event_time),
    event_time DateTime CODEC(Delta(4), Default),
    hostname LowCardinality(String),
    metric LowCardinality(String),
    key LowCardinality(String),
    value Float64
)
ENGINE = ReplacingMergeTree
PARTITION BY toYYYYMM(event_date)
ORDER BY (hostname, metric, key, event_time);

GRANT INSERT ON default.runner_metrics TO ci;
```

The generated schema has no `TTL`. Set one according to the retention policy of CI Logs.

Runners collect one sample per second and send batches every ten seconds over HTTPS.
The `hostname` column holds the EC2 instance ID
so it can be matched to `instance_id` in CI logs. Use `FINAL` when counting samples exactly,
as retries can insert duplicates before `ReplacingMergeTree` merges them.

```sql
SELECT hostname, max(event_time) AS last_sample, uniqExact(metric) AS metrics
FROM default.runner_metrics
WHERE event_time >= now() - INTERVAL 5 MINUTE
GROUP BY hostname
ORDER BY last_sample DESC;
```
