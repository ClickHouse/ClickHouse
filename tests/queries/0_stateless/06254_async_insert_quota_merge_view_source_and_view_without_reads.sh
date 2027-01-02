#!/usr/bin/env bash
# 1. Inserts into a table whose materialized view reads a remote table through the `merge` table function are batched
#    only with the inserts of the same quota key, which the flush sends to the remote server, as for a synchronous insert.
# 2. An exhausted `read_rows` quota of the user who inserts does not reject an asynchronous insert into a table whose
#    materialized view reads only the inserted block, as for a synchronous insert; it still rejects one into a table
#    whose materialized view reads a table function.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06254_${CLICKHOUSE_DATABASE}"
Q="quota_06254_${CLICKHOUSE_DATABASE}"
RU="remote_user_06254_${CLICKHOUSE_DATABASE}"
RQ="remote_quota_06254_${CLICKHOUSE_DATABASE}"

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

echo "remote table through merge"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE merge_src (x UInt64) ENGINE = Null"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE merge_dst (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE lookup (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "INSERT INTO lookup VALUES (10)"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${RU}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.lookup TO ${RU}"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE remote_lookup AS remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', '${CLICKHOUSE_DATABASE}', 'lookup', '${RU}', '')"
# Strictly keyed by the client key: a query without one is rejected with `QUOTA_REQUIRES_CLIENT_KEY`.
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${RQ} KEYED BY client_key FOR INTERVAL 100 YEAR MAX read_rows = 1000 TO ${RU}"
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW merge_mv TO merge_dst AS SELECT x + (SELECT sum(x) FROM merge('${CLICKHOUSE_DATABASE}', '^remote_lookup\$')) AS x FROM merge_src"

# `127.0.0.2` is a local address: without `prefer_localhost_replica = 0`, `remote` reads it locally.
# With `serialize_query_plan = 1`, the remote server does not charge the reads to the quota of its user:
# https://github.com/ClickHouse/ClickHouse/issues/143064
for key in a b
do
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&${QUEUE_SETTINGS}&prefer_localhost_replica=0&serialize_query_plan=0&quota_key=${key}&query=INSERT+INTO+merge_src+FORMAT+JSONEachRow" -d '{"x":1}'
done
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE merge_src"
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count(), sum(x) FROM merge_dst"
${CLICKHOUSE_CLIENT} -q "SELECT quota_key, read_rows FROM system.quotas_usage WHERE quota_name = '${RQ}' AND quota_key IN ('a', 'b') ORDER BY quota_key"

echo "exhausted read_rows and views"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE simple_src (x UInt64) ENGINE = Null"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE simple_dst (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW simple_mv TO simple_dst AS SELECT x FROM simple_src"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE reading_src (x UInt64) ENGINE = Null"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE reading_dst (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW reading_mv TO reading_dst AS SELECT x + (SELECT sum(number) FROM numbers(100)) AS x FROM reading_src"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT CREATE TEMPORARY TABLE ON *.* TO ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} KEYED BY user_name FOR INTERVAL 100 YEAR MAX read_rows = 10 TO ${U}"

# Exhausts the read quota of the user.
${CLICKHOUSE_CLIENT} --user "${U}" -q "SELECT sum(number) FROM numbers(100)" 2>&1 | grep -o -m1 -F 'QUOTA_EXCEEDED'
for async_insert in 0 1
do
    ${CLICKHOUSE_CLIENT} --user "${U}" --async_insert "${async_insert}" --wait_for_async_insert 1 -q "INSERT INTO simple_src VALUES (1)"
done
${CLICKHOUSE_CLIENT} -q "SELECT 'simple rows:', count() FROM simple_dst"

${CLICKHOUSE_CLIENT} --user "${U}" --async_insert 1 --wait_for_async_insert 1 -q "INSERT INTO reading_src VALUES (1)" 2>&1 | grep -o -m1 -F 'QUOTA_EXCEEDED'
${CLICKHOUSE_CLIENT} -q "SELECT 'reading rows:', count() FROM reading_dst"

cleanup
