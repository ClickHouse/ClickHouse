#!/usr/bin/env bash

# The access to the target tables of a `TimeSeries` table is checked only by the nested `INSERT`s of `TimeSeriesSink`,
# which run in the flush on the asynchronous insert queue route. So an `INSERT ... SELECT` takes that route only with a
# table-level `INSERT` grant on each target. Otherwise it stays synchronous: a missing grant is reported to the client
# even with `wait_for_async_insert = 0`, and column-level grants on the targets still allow the insert.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLIENT="$CLICKHOUSE_CLIENT --enable_parallel_replicas 0"
user="u_${CLICKHOUSE_DATABASE}_ts_writer"
qid_prefix="${CLICKHOUSE_DATABASE}_ts_target_grants"

$CLIENT -q "DROP USER IF EXISTS ${user}"
$CLIENT -q "DROP TABLE IF EXISTS ts"
$CLIENT --enable_time_series_table 1 -q "CREATE TABLE ts ENGINE = TimeSeries"
$CLIENT -q "CREATE USER ${user} NOT IDENTIFIED"
$CLIENT -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.ts TO ${user}"

run_insert()
{
    local label=$1
    local metric_name=$2
    local wait_for_async_insert=$3
    local output
    # `async_insert_max_data_size` is set so that a randomized small value cannot change the route.
    output=$($CLIENT --user "${user}" --query_id "${qid_prefix}_${label}" \
        --async_insert 1 --async_insert_select_as_async_insert 1 --wait_for_async_insert "${wait_for_async_insert}" \
        --async_insert_max_data_size 10485760 --deduplicate_insert_select enable_when_possible \
        -q "INSERT INTO ts (metric_name, tags, samples)
            SELECT '${metric_name}', map('job', 'api'), [(toDateTime64('2026-01-01 00:00:00', 3, 'UTC'), 1.0)]" 2>&1)
    # Any error is printed by its name, so an unexpected one shows up in the diff.
    if [ -n "${output}" ]; then
        local error_name
        error_name=$(grep -o -m1 -E '\([A-Z_]+\)' <<< "${output}")
        local names_target=0
        grep -q -E '\.inner(_id)?\.' <<< "${output}" && names_target=1
        echo "${label}: error ${error_name:-<none>}, names a target table: ${names_target}"
    fi
    $CLIENT -q "SYSTEM FLUSH ASYNC INSERT QUEUE ts"
    echo "${label}: $($CLIENT -q "SELECT arraySort(groupUniqArray(metric_name)) FROM timeSeriesTags(ts)")"
}

# Prints a `GRANT` of `INSERT` on each target table matching `$1`, column by column when `$2` is `columns`.
grant_targets()
{
    local table_pattern=$1
    local granularity=$2
    $CLIENT --param_table_pattern="${table_pattern}" --param_granularity="${granularity}" -q "
        SELECT 'GRANT INSERT'
            || if({granularity:String} = 'columns', '(' || arrayStringConcat(groupArray('\`' || name || '\`'), ', ') || ')', '')
            || ' ON \`' || database || '\`.\`' || table || '\` TO ${user}'
        FROM system.columns
        WHERE database = currentDatabase() AND table LIKE {table_pattern:String}
        GROUP BY database, table
        FORMAT TSVRaw" | while read -r grant_query; do
        $CLIENT -q "${grant_query}"
    done
}

# No grant on the target tables: the denial reaches the client although `wait_for_async_insert = 0`.
run_insert no_target_grants denied 0

# A table-level grant on the samples target only: one target granted is not enough, all of them are checked.
grant_targets '.inner%.samples.%' table
run_insert some_target_grants partially_granted 0

# Column-level grants on every column of every target table: synchronous, and the insert succeeds.
grant_targets '.inner%' columns
run_insert column_grants by_column 0

# Table-level grants on each target table by name: the insert takes the asynchronous insert queue route.
# It waits for the flush: `SYSTEM FLUSH ASYNC INSERT QUEUE ts` does not wait for a batch the queue's own
# timeout has already started to flush, so with `wait_for_async_insert = 0` the row could be read too early.
grant_targets '.inner%' table
run_insert table_grants by_table 1

$CLIENT -q "SYSTEM FLUSH LOGS query_log"
echo "-- route of each query"
$CLIENT -q "
SELECT
    replaceOne(query_id, '${qid_prefix}_', '') AS label,
    type,
    ProfileEvents['AsyncInsertQuery'] > 0 AS used_async_queue
FROM system.query_log
WHERE event_date >= yesterday()
  AND current_database = currentDatabase()
  AND type != 'QueryStart'
  AND query_id LIKE '${qid_prefix}_%'
ORDER BY event_time_microseconds
"

$CLIENT -q "DROP USER ${user}"
$CLIENT -q "DROP TABLE ts"
