#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="$CLICKHOUSE_CLIENT --enable_time_series_table 1 --enable_parallel_replicas 0"

$CLIENT -q "DROP TABLE IF EXISTS ts_async, ts_sync"
$CLIENT -q "CREATE TABLE ts_async ENGINE = TimeSeries"
$CLIENT -q "CREATE TABLE ts_sync ENGINE = TimeSeries"

rows="('http_requests', {'job': 'api'}, [(now64(3), 1.5)], 'http_requests', 'counter', 'requests', 'Total requests'),
('up', {'job': 'api'}, [(now64(3), 1.0)], 'up', 'gauge', '', 'Target up')"

qid_prefix="${CLICKHOUSE_DATABASE}_lazy_sink"

# The native client sends the rows as a block, so the server builds the sink before the block goes to the async insert queue.
printf '%s\n' "$rows" | $CLIENT --async_insert 1 --wait_for_async_insert 1 --query_id "${qid_prefix}_async" \
    -q "INSERT INTO ts_async (metric_name, tags, samples, metric_family, type, unit, help) FORMAT Values"

printf '%s\n' "$rows" | $CLIENT --async_insert 0 --query_id "${qid_prefix}_sync" \
    -q "INSERT INTO ts_sync (metric_name, tags, samples, metric_family, type, unit, help) FORMAT Values"

$CLIENT --async_insert 0 --query_id "${qid_prefix}_empty" \
    -q "INSERT INTO ts_sync (metric_name, tags, samples, metric_family, type, unit, help) SELECT '', map(), [], '', '', '', '' FROM numbers(0)"

$CLIENT -q "SYSTEM FLUSH LOGS query_log"

echo "-- inner target tables opened by each query"
$CLIENT -q "
SELECT
    replaceOne(query_id, '${qid_prefix}_', '') AS label,
    ProfileEvents['AsyncInsertQuery'] > 0 AS used_async_queue,
    arrayCount(t -> t LIKE '%.inner_id.%' OR t LIKE '%.inner.%', tables) AS inner_tables
FROM system.query_log
WHERE event_date >= yesterday()
  AND current_database = currentDatabase()
  AND type = 'QueryFinish'
  AND query_id LIKE '${qid_prefix}_%'
ORDER BY label
"

echo "-- rows written through the lazily created pipelines"
$CLIENT -q "
SELECT
    (SELECT count() FROM timeSeriesTags(ts_async)),
    (SELECT count() FROM timeSeriesSamples(ts_async)),
    (SELECT count() FROM timeSeriesMetricFamilies(ts_async)),
    (SELECT count() FROM timeSeriesTags(ts_sync)),
    (SELECT count() FROM timeSeriesSamples(ts_sync)),
    (SELECT count() FROM timeSeriesMetricFamilies(ts_sync))
"

$CLIENT -q "DROP TABLE ts_async, ts_sync"
