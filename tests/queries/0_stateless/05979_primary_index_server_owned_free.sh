#!/usr/bin/env bash
# Tags: no-fasttest

# The in-memory primary index of a written part is allocated as the server's (under the `User` blocker),
# so it must be freed as the server's too: when a query unloads it, and when a failed insert drops the writer.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

profile="--async_insert 0 --max_untracked_memory 0 --memory_profiler_sample_probability 1 --memory_profiler_sample_min_allocation_size 100000"
prefix="${CLICKHOUSE_DATABASE}_${RANDOM}"

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS t_index_unload;
    DROP TABLE IF EXISTS t_index_failed_insert;
    CREATE TABLE t_index_unload (k String) ENGINE = MergeTree ORDER BY k
        SETTINGS index_granularity = 1, use_primary_key_cache = 0;
    CREATE TABLE t_index_failed_insert (k String, PROJECTION p (SELECT throwIf(k != '') AS x ORDER BY x)) ENGINE = MergeTree ORDER BY k
        SETTINGS index_granularity = 1, use_primary_key_cache = 0;
"

# shellcheck disable=SC2086
$CLICKHOUSE_CLIENT $profile --query_id "${prefix}_insert" -q "INSERT INTO t_index_unload SELECT repeat(toString(number), 300) FROM numbers(3000)"
# shellcheck disable=SC2086
$CLICKHOUSE_CLIENT $profile --query_id "${prefix}_unload" -q "SYSTEM UNLOAD PRIMARY KEY t_index_unload"
# shellcheck disable=SC2086
$CLICKHOUSE_CLIENT $profile --query_id "${prefix}_failed_insert" -q "INSERT INTO t_index_failed_insert SELECT repeat(toString(number), 300) FROM numbers(3000)" 2>&1 | grep -o -m1 "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS trace_log"

# What a part writer allocates under the `User` blocker is the in-memory index (found by the stack of the allocation),
# and the next sample of the same pointer is its free, which has to be under the blocker too.
for query in unload failed_insert; do
    $CLICKHOUSE_CLIENT -q "
        SELECT '$query', count() > 0 AS has_index_buffers, countIf(free_context != 'User') AS freed_outside_the_scope
        FROM
        (
            SELECT
                size,
                memory_blocked_context,
                trace,
                leadInFrame(size) OVER w AS free_size,
                leadInFrame(memory_blocked_context) OVER w AS free_context,
                leadInFrame(query_id) OVER w AS free_query_id
            FROM system.trace_log
            WHERE event_date >= yesterday() AND trace_type = 'MemorySample' AND query_id IN ('${prefix}_insert', '${prefix}_unload', '${prefix}_failed_insert')
            WINDOW w AS (PARTITION BY ptr ORDER BY timestamp_ns ROWS BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING)
        )
        WHERE size > 0 AND memory_blocked_context = 'User' AND free_size < 0 AND free_query_id = '${prefix}_$query'
            AND arrayExists(address -> match(demangle(addressToSymbol(address)), 'MergeTreeDataPartWriter'), trace)
        SETTINGS allow_introspection_functions = 1
    "
done

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE t_index_unload;
    DROP TABLE t_index_failed_insert;
"
