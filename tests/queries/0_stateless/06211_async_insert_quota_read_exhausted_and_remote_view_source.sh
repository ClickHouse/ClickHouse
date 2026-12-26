#!/usr/bin/env bash
# 1. The flush of asynchronous inserts charges what a materialized view reads to the buckets that not all of its inserts
#    share (here, of different client keys) after the flush, without a check. A bucket whose `read_rows` are exhausted
#    this way rejects the following inserts of its client, so its reads do not grow without bound across flushes.
# 2. Inserts into a table whose materialized view reads through `remote` (in a scalar subquery) are batched only with the
#    inserts of the same quota key, which the flush sends to the remote server, as for a synchronous insert.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06211_${CLICKHOUSE_DATABASE}"
Q="quota_06211_${CLICKHOUSE_DATABASE}"
RU="remote_user_06211_${CLICKHOUSE_DATABASE}"
RQ="remote_quota_06211_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${RQ}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${RU}"
}
cleanup

# The inserts stay in the queue until the flush is forced: the timeout is long and not adaptive.
QUEUE_SETTINGS="async_insert=1&wait_for_async_insert=0&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_min_ms=600000&async_insert_busy_timeout_max_ms=600000"

echo "exhausted read_rows"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x"
# The view has no `SQL SECURITY`, so it runs as the user who inserts, with the quota of that user.
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv TO dst AS SELECT x + (SELECT sum(number) FROM numbers(100)) AS x FROM src"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} KEYED BY client_key FOR INTERVAL 100 YEAR MAX read_rows = 10 TO ${U}"

URL="${CLICKHOUSE_URL}&user=${U}&${QUEUE_SETTINGS}"
for batch in 1 2 3
do
    for key in a b
    do
        ${CLICKHOUSE_CURL} -sS "${URL}&quota_key=${key}&query=INSERT+INTO+src+FORMAT+JSONEachRow" -d '{"x":1}'
    done
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE src" 2>&1 | grep -v -F 'QUOTA_EXCEEDED'
    ${CLICKHOUSE_CLIENT} -q "SELECT 'batch ${batch}, rows:', count() FROM dst"
done
# Both buckets were charged with their shares of the first flush only.
${CLICKHOUSE_CLIENT} -q "SELECT quota_key, read_rows FROM system.quotas_usage WHERE quota_name = '${Q}' AND quota_key IN ('a', 'b') ORDER BY quota_key"

echo "remote source of a view"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE remote_src (x UInt64) ENGINE = Null"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE remote_dst (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE lookup (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "INSERT INTO lookup VALUES (10)"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${RU}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.lookup TO ${RU}"
# A query without a client key is charged to the bucket of the user name, so the buckets `a` and `b` are charged only
# if the flush sends the client keys to the remote server. Creating the view evaluates its scalar subquery, which in a
# `Replicated` database runs without the client key of the query, so the quota must not require one.
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${RQ} KEYED BY client_key, user_name FOR INTERVAL 100 YEAR MAX read_rows = 1000 TO ${RU}"
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW remote_mv TO remote_dst AS
    SELECT x + (SELECT sum(x) FROM remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', '${CLICKHOUSE_DATABASE}', 'lookup', '${RU}', '')) AS x
    FROM remote_src"

# `127.0.0.2` is a local address: without `prefer_localhost_replica = 0`, `remote` reads it locally, as the user who
# inserts, and nothing is charged to the quota of the remote user.
# With `serialize_query_plan = 1`, the remote server does not charge the reads to the quota of its user:
# https://github.com/ClickHouse/ClickHouse/issues/143064
for key in a b
do
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&${QUEUE_SETTINGS}&prefer_localhost_replica=0&serialize_query_plan=0&quota_key=${key}&query=INSERT+INTO+remote_src+FORMAT+JSONEachRow" -d '{"x":1}'
done
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE remote_src"
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count(), sum(x) FROM remote_dst"
${CLICKHOUSE_CLIENT} -q "SELECT quota_key, read_rows FROM system.quotas_usage WHERE quota_name = '${RQ}' AND quota_key IN ('a', 'b') ORDER BY quota_key"

cleanup
