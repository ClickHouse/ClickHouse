#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `INSERT ... SELECT` on the async insert queue route publishes the query cache entry of its subquery.

TAG="${CLICKHOUSE_DATABASE}_subquery"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst (n UInt64) ENGINE = MergeTree ORDER BY n"

${CLICKHOUSE_CLIENT} -q "
    INSERT INTO dst
    SELECT n FROM
    (
        SELECT number AS n FROM numbers(3)
        SETTINGS use_query_cache = 1, query_cache_min_query_runs = 0, query_cache_tag = '$TAG'
    )
    SETTINGS async_insert = 1, async_insert_select_as_async_insert = 1, wait_for_async_insert = 1,
             async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_ms = 1, enable_parallel_replicas = 0
"

${CLICKHOUSE_CLIENT} -q "
    SYSTEM FLUSH LOGS asynchronous_insert_log;
    SELECT count() FROM system.asynchronous_insert_log
    WHERE event_date >= yesterday() AND database = currentDatabase() AND table = 'dst';
    SELECT count() FROM system.query_cache WHERE tag = '$TAG' AND is_subquery;
"
