#!/usr/bin/env bash
# The flush of asynchronous inserts charges `read_rows` quotas only with what the materialized views read, not with the
# inserted data itself, as for a synchronous insert. And the inserts of clients that differ only by what the quota is not
# keyed by (here, the client key under a quota keyed by the user name) belong to one bucket of it, so the reads of their
# flush are checked against its limit.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06168_${CLICKHOUSE_DATABASE}"
Q="quota_06168_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE TABLE plain (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x"
# The view has no `SQL SECURITY`, so it runs as the user who inserts, with the quota of that user.
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv TO dst AS SELECT x + (SELECT sum(number) FROM numbers(100)) AS x FROM src"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} KEYED BY user_name FOR INTERVAL 100 YEAR MAX read_rows = 10 TO ${U}"

echo "a plain insert of more rows than the limit to read does not read anything"
for async_insert in 1 0
do
    ${CLICKHOUSE_CLIENT} --user "${U}" --async_insert "${async_insert}" --wait_for_async_insert 1 -q "INSERT INTO plain VALUES (1), (2), (3), (4), (5), (6), (7), (8), (9), (10), (11), (12), (13), (14), (15)"
done
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count() FROM plain"
${CLICKHOUSE_CLIENT} -q "SELECT 'read_rows:', read_rows FROM system.quotas_usage WHERE quota_name = '${Q}' AND quota_key = '${U}'"

# The inserts stay in the queue until the flush is forced: the timeout is long and not adaptive.
URL="${CLICKHOUSE_URL}&user=${U}&async_insert=1&wait_for_async_insert=0&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_min_ms=600000&async_insert_busy_timeout_max_ms=600000"
${CLICKHOUSE_CURL} -sS "${URL}&quota_key=a&query=INSERT+INTO+src+FORMAT+JSONEachRow" -d '{"x":1}'
${CLICKHOUSE_CURL} -sS "${URL}&quota_key=b&query=INSERT+INTO+src+FORMAT+JSONEachRow" -d '{"x":2}'
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE src" 2>&1 | grep -v -F 'QUOTA_EXCEEDED'

echo "the scalar subquery of the view exceeds the limit of 10 rows to read of the bucket of both clients"
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count() FROM dst"
${CLICKHOUSE_CLIENT} -q "SELECT 'read_rows:', read_rows >= 100 FROM system.quotas_usage WHERE quota_name = '${Q}' AND quota_key = '${U}'"

cleanup
