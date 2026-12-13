#!/usr/bin/env bash
# The flush of asynchronous inserts checks what its materialized views read against the limits of every bucket that all
# its inserts are charged to, even when the clients are governed by other quotas as well, whose buckets differ: here, a
# quota keyed by the user name limits the rows to read, and another one, keyed by the client key, only counts queries.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06169_${CLICKHOUSE_DATABASE}"
Q_SHARED="quota_06169_shared_${CLICKHOUSE_DATABASE}"
Q_PER_KEY="quota_06169_per_key_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q_SHARED}"
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q_PER_KEY}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x"
# The view has no `SQL SECURITY`, so it runs as the user who inserts, with the quota of that user.
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv TO dst AS SELECT x + (SELECT sum(number) FROM numbers(100)) AS x FROM src"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q_SHARED} KEYED BY user_name FOR INTERVAL 100 YEAR MAX read_rows = 10 TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q_PER_KEY} KEYED BY client_key FOR INTERVAL 100 YEAR MAX queries = 1000000 TO ${U}"

# The inserts stay in the queue until the flush is forced: the timeout is long and not adaptive.
URL="${CLICKHOUSE_URL}&user=${U}&async_insert=1&wait_for_async_insert=0&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_min_ms=600000&async_insert_busy_timeout_max_ms=600000"
for _ in 1 2
do
    ${CLICKHOUSE_CURL} -sS "${URL}&quota_key=a&query=INSERT+INTO+src+FORMAT+JSONEachRow" -d '{"x":1}'
    ${CLICKHOUSE_CURL} -sS "${URL}&quota_key=b&query=INSERT+INTO+src+FORMAT+JSONEachRow" -d '{"x":2}'
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE src" 2>&1 | grep -v -F 'QUOTA_EXCEEDED'
done

echo "the scalar subquery of the view exceeds the limit of 10 rows to read of the bucket of both clients in every flush"
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count() FROM dst"
${CLICKHOUSE_CLIENT} -q "SELECT 'read_rows:', read_rows >= 100 FROM system.quotas_usage WHERE quota_name = '${Q_SHARED}' AND quota_key = '${U}'"
# The buckets of the client keys get their shares of the reads (the bucket with an empty key is created at authentication).
${CLICKHOUSE_CLIENT} -q "SELECT 'read_rows of the client keys:', quota_key, read_rows > 0 FROM system.quotas_usage WHERE quota_name = '${Q_PER_KEY}' AND quota_key != '' ORDER BY quota_key"

cleanup
