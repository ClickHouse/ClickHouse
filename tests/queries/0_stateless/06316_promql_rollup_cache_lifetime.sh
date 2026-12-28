#!/usr/bin/env bash
# Tags: no-fasttest
# PromQL requires ANTLR4.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -euo pipefail

# Isolate process-wide cache counters from other tests.
$CLICKHOUSE_LOCAL --multiquery <<'SQL'
SET enable_time_series_table = 1;
SET enable_time_series_aggregate_functions = 1;
SET use_query_cache = 0;
SET use_time_series_rollup_cache = 1;
CREATE TABLE a ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
CREATE TABLE b ENGINE = TimeSeries SETTINGS recent_samples_ttl_seconds = 0;
INSERT INTO a (metric_name, tags, samples) VALUES ('m', {'job':'x'}, [(100,5.), (110,6.)]);

SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(a, 'sum_over_time(m[10s])', 100, 110, 10);
SELECT count() FROM prometheusQueryRange(a, 'max_over_time(m[10s])', 100, 110, 10);
SELECT count() FROM prometheusQueryRange(b, 'sum_over_time(m[10s])', 100, 110, 10);
SELECT value FROM system.metrics WHERE metric = 'TimeSeriesRollupCacheEntries';

-- Refresh only one key after a backfill. Clearing a must also remove the old max, while retaining b.
INSERT INTO a (metric_name, tags, samples) VALUES ('m', {'job':'x'}, [(105,7.)]);
SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(a, 'sum_over_time(m[10s])', 100, 110, 10);
SELECT value FROM system.metrics WHERE metric = 'TimeSeriesRollupCacheEntries';
SYSTEM CLEAR TIME SERIES CACHES a;
SELECT value FROM system.metrics WHERE metric = 'TimeSeriesRollupCacheEntries';

SELECT arrayMap(p -> p.2, samples) FROM prometheusQueryRange(a, 'max_over_time(m[10s])', 100, 110, 10);
DROP TABLE a SYNC;
SELECT value FROM system.metrics WHERE metric = 'TimeSeriesRollupCacheEntries';
DROP TABLE b SYNC;
SELECT metric, value FROM system.metrics WHERE metric LIKE 'TimeSeriesRollupCache%' ORDER BY metric;
SQL
