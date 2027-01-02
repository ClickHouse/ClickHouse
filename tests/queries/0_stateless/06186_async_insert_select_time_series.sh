#!/usr/bin/env bash

# An `INSERT ... SELECT` into a `TimeSeries` table takes the asynchronous insert queue route when the targets
# are local `MergeTree` tables without dependent views and the insert is not deduplicated; otherwise it is synchronous.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="$CLICKHOUSE_CLIENT --enable_time_series_table 1 --enable_parallel_replicas 0 --async_insert 1 --async_insert_select_as_async_insert 1 --deduplicate_insert_select enable_when_possible"
qid_prefix="${CLICKHOUSE_DATABASE}_ts_async_select"

row="SELECT 'up' AS metric_name, map('job', 'api') AS tags, [(toDateTime64('2026-01-01 00:00:00', 3, 'UTC'), 1.0)] AS samples"
columns="(metric_name, tags, samples)"

run_case()
{
    local label=$1
    shift
    $CLIENT "$@" --query_id "${qid_prefix}_${label}" -q "$QUERY"
    $CLIENT -q "SYSTEM FLUSH ASYNC INSERT QUEUE ts"
    # Distinct series only: the tags and samples tables may keep unmerged duplicate rows.
    echo "$label: $($CLIENT -q "SELECT (SELECT arraySort(groupUniqArray((metric_name, tags['job']))) FROM timeSeriesTags(ts)), (SELECT uniqExact(id) FROM timeSeriesSamples(ts))")"
}

$CLIENT -q "DROP TABLE IF EXISTS ts"
$CLIENT -q "CREATE TABLE ts ENGINE = TimeSeries"

# A single small block goes through the queue. Every case waits for its flush: `SYSTEM FLUSH ASYNC INSERT QUEUE ts`
# does not wait for a batch the queue's own timeout has already started to flush, so the data could be read too early.
QUERY="INSERT INTO ts $columns $row" run_case queued_wait --wait_for_async_insert 1

# A result of several blocks falls back to the synchronous route. `max_block_size` is set in the query, so a randomized session value doesn't override it.
QUERY="INSERT INTO ts $columns SELECT 'up', map('job', toString(number)), [(toDateTime64('2026-01-01 00:00:00', 3, 'UTC'), 1.0)] FROM numbers(3) SETTINGS max_block_size = 1" \
    run_case several_blocks --wait_for_async_insert 1

# A sorted `SELECT` is deduplicated, and deduplication keeps an insert into a `TimeSeries` table synchronous.
QUERY="INSERT INTO ts $columns SELECT 'down', map('job', 'api'), [(toDateTime64('2026-01-01 00:00:00', 3, 'UTC'), 0.0)] ORDER BY ALL" \
    run_case deduplicated --wait_for_async_insert 1

# A `SELECT` reading a target table reads the destination. The `tags` map read back holds `__name__` too, so only `job` is copied.
QUERY="INSERT INTO ts $columns SELECT 'copy', map('job', tags['job']), [(toDateTime64('2026-01-02 00:00:00', 3, 'UTC'), 2.0)] FROM timeSeriesTags(ts) WHERE metric_name = 'down'" \
    run_case reads_target --wait_for_async_insert 1

# A dependent view of a target table is behind the nested `INSERT` of `TimeSeriesSink`.
# The exact prefixes: a default `TimeSeries` table also has a recent samples inner table (`.inner_id.recentsamples.<uuid>`).
samples_table=$($CLIENT -q "SELECT name FROM system.tables WHERE database = currentDatabase() AND (name LIKE '.inner_id.samples.%' OR name LIKE '.inner.samples.%')")
$CLIENT -q "CREATE TABLE samples_copy (rows UInt64) ENGINE = MergeTree ORDER BY rows"
$CLIENT -q "CREATE MATERIALIZED VIEW samples_mv TO samples_copy AS SELECT count() AS rows FROM \`$samples_table\`"
QUERY="INSERT INTO ts $columns SELECT 'viewed', map('job', 'api'), [(toDateTime64('2026-01-03 00:00:00', 3, 'UTC'), 3.0)]" \
    run_case target_has_view --wait_for_async_insert 1
echo "rows in the view: $($CLIENT -q "SELECT count() FROM samples_copy")"

$CLIENT -q "SYSTEM FLUSH LOGS query_log"
echo "-- route of each query"
$CLIENT -q "
SELECT
    replaceOne(query_id, '${qid_prefix}_', '') AS label,
    ProfileEvents['AsyncInsertQuery'] > 0 AS used_async_queue
FROM system.query_log
WHERE event_date >= yesterday()
  AND current_database = currentDatabase()
  AND type = 'QueryFinish'
  AND query_id LIKE '${qid_prefix}_%'
ORDER BY event_time_microseconds
"

$CLIENT -q "DROP TABLE samples_mv"
$CLIENT -q "DROP TABLE samples_copy"
$CLIENT -q "DROP TABLE ts"
