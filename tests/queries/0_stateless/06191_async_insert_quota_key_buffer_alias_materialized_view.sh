#!/usr/bin/env bash
# Asynchronous inserts with different quota keys are not coalesced into one flush when the insert reaches a storage that
# uses the quota key: a remote storage, which sends it to the remote servers, or a `Buffer`, which saves it with the rows
# to restore it when it flushes them to its destination. Also when the insert addresses a materialized view or an
# `Alias` directly, whose target leads to such a storage. A flush of inserts with different keys has no quota key, and
# then a quota `KEYED BY client_key` rejects it with `QUOTA_REQUIRES_CLIENT_KEY`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06191_${CLICKHOUSE_DATABASE}"
Q="quota_06191_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} KEYED BY client_key FOR INTERVAL 100 YEAR MAX written_rows = 1000000 TO ${U}"

${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE buffer_dst (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE buffer_src (x UInt64) ENGINE = Buffer(currentDatabase(), buffer_dst, 1, 100000, 100000, 1000000, 1000000, 100000000, 100000000);
    CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE src_alias ENGINE = Alias(currentDatabase(), 'src');
    CREATE TABLE mid (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x;
    CREATE TABLE remote_dst (x UInt64) AS remote('127.0.0.1:${CLICKHOUSE_PORT_TCP}', currentDatabase(), 'dst', '${U}', '');
    CREATE MATERIALIZED VIEW mv_mid TO mid AS SELECT x FROM src;
    CREATE MATERIALIZED VIEW mv_dst TO remote_dst AS SELECT x FROM mid;"

# The inserts stay in the queue until the flush is forced: the timeout is long and not adaptive. The remote insert is sent
# in the foreground, so that it is a part of the flush, through a connection even to the local server.
URL="${CLICKHOUSE_URL}&user=${U}&async_insert=1&wait_for_async_insert=0&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_min_ms=600000&async_insert_busy_timeout_max_ms=600000&distributed_foreground_insert=1&prefer_localhost_replica=0"

echo "Buffer"
${CLICKHOUSE_CURL} -sS "${URL}&quota_key=a&query=INSERT+INTO+buffer_src+FORMAT+JSONEachRow" -d '{"x":1}'
${CLICKHOUSE_CURL} -sS "${URL}&quota_key=b&query=INSERT+INTO+buffer_src+FORMAT+JSONEachRow" -d '{"x":2}'
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE buffer_src"
${CLICKHOUSE_CLIENT} -q "OPTIMIZE TABLE buffer_src"
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count(), sum(x) FROM buffer_dst"

# The remote insert into `dst` is asynchronous itself, with the settings above.
echo "materialized view"
${CLICKHOUSE_CURL} -sS "${URL}&quota_key=a&query=INSERT+INTO+mv_mid+FORMAT+JSONEachRow" -d '{"x":1}'
${CLICKHOUSE_CURL} -sS "${URL}&quota_key=b&query=INSERT+INTO+mv_mid+FORMAT+JSONEachRow" -d '{"x":2}'
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE mv_mid"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE dst"
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count(), sum(x) FROM dst"

echo "Alias"
${CLICKHOUSE_CURL} -sS "${URL}&quota_key=a&query=INSERT+INTO+src_alias+FORMAT+JSONEachRow" -d '{"x":3}'
${CLICKHOUSE_CURL} -sS "${URL}&quota_key=b&query=INSERT+INTO+src_alias+FORMAT+JSONEachRow" -d '{"x":4}'
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE src_alias"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE dst"
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count(), sum(x) FROM dst"

cleanup
