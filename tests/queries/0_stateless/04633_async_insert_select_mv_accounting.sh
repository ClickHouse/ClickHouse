#!/usr/bin/env bash
# Tags: no-parallel-replicas
# no-parallel-replicas: an `INSERT ... SELECT` with parallel replicas does not reach the queue.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An async `INSERT ... SELECT` into a table with a materialized view is accounted like an async
# `INSERT ... VALUES`: the client query reports the destination rows, the flush query reports
# every write, the profile events of the view and its `query_views_log` row.

SETTINGS="async_insert_select_as_async_insert = 1, wait_for_async_insert = 1, max_threads = 1, max_insert_threads = 1,
    async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_ms = 1, log_query_views = 1"

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE src (n UInt64) ENGINE = MergeTree ORDER BY n;
    CREATE TABLE dst (n UInt64, k UInt8) ENGINE = MergeTree ORDER BY n;
    CREATE MATERIALIZED VIEW mv TO dst AS SELECT n, arrayJoin([1, 2]) + sleepEachRow(0.001) AS k FROM src;
"

PREFIX="${CLICKHOUSE_DATABASE}_04633"
${CLICKHOUSE_CLIENT} --query_id "${PREFIX}_values_async" -q "INSERT INTO src SETTINGS async_insert = 1, $SETTINGS VALUES (1), (2), (3)"
${CLICKHOUSE_CLIENT} --query_id "${PREFIX}_select_async" -q "INSERT INTO src SELECT number FROM numbers(3) SETTINGS async_insert = 1, $SETTINGS"
${CLICKHOUSE_CLIENT} --query_id "${PREFIX}_select_sync" -q "INSERT INTO src SELECT number FROM numbers(3) SETTINGS async_insert = 0, $SETTINGS"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM dst"

# A log element is queued for writing after the query returns, so one FLUSH LOGS right after can
# miss it: https://github.com/ClickHouse/ClickHouse/issues/84364.
for _ in $(seq 1 60); do
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log, query_views_log, asynchronous_insert_log"
    ready=$(${CLICKHOUSE_CLIENT} -q "
        SELECT count() = 2 AND (SELECT count() FROM system.query_views_log WHERE initial_query_id IN
            (SELECT flush_query_id FROM system.asynchronous_insert_log WHERE database = currentDatabase() AND flush_query_id != '')) = 2
        FROM system.query_log
        WHERE event_date >= yesterday() AND type = 'QueryFinish' AND query_id IN
            (SELECT flush_query_id FROM system.asynchronous_insert_log WHERE database = currentDatabase() AND flush_query_id != '')
    ")
    [ "$ready" = 1 ] && break
    sleep 0.5
done

# Per query: written rows, inserted rows, sleep calls of the view and `query_views_log` rows; on the
# queue route, the same for the flush query found through `asynchronous_insert_log`.
${CLICKHOUSE_CLIENT} -q "
    WITH
        (SELECT groupArray((query_id, flush_query_id)) FROM system.asynchronous_insert_log
         WHERE database = currentDatabase() AND flush_query_id != '') AS flushes,
        (SELECT groupArray((query_id, written_rows, ProfileEvents['InsertedRows'], ProfileEvents['SleepFunctionCalls']))
         FROM system.query_log WHERE event_date >= yesterday() AND type = 'QueryFinish'
           AND (query_id LIKE '${PREFIX}_%' OR has(flushes.2, query_id))) AS queries,
        (SELECT groupArray(initial_query_id) FROM system.query_views_log
         WHERE event_date >= yesterday() AND (initial_query_id LIKE '${PREFIX}_%' OR has(flushes.2, initial_query_id))) AS views,
        (id -> tupleElement(arrayFirst(q -> q.1 = id, queries), 2, 0)) AS written,
        (id -> tupleElement(arrayFirst(q -> q.1 = id, queries), 3, 0)) AS inserted,
        (id -> tupleElement(arrayFirst(q -> q.1 = id, queries), 4, 0)) AS sleeps,
        (id -> countEqual(views, id)) AS view_rows
    SELECT
        replaceOne(client, '${PREFIX}_', '') AS name,
        written(client), inserted(client), sleeps(client), view_rows(client),
        flush != '' AS queued,
        written(flush), inserted(flush), sleeps(flush), view_rows(flush)
    FROM
    (
        SELECT arrayJoin(['${PREFIX}_values_async', '${PREFIX}_select_async', '${PREFIX}_select_sync']) AS client,
               tupleElement(arrayFirst(f -> f.1 = client, flushes), 2, '') AS flush
    )
    FORMAT TSVWithNames
"
