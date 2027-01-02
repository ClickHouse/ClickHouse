#!/usr/bin/env bash
# 1. A materialized view whose scalar subquery reads the view's own source reads that table, with the reads charged to
#    the quota: once the `read_rows` of the buckets are exhausted by a flush that mixes client keys, the following
#    inserts of these clients are rejected, so the reads do not grow across flushes.
# 2. An entry is charged with the bytes of its own parsed columns: its `LowCardinality` values that already occur in the
#    entry of another client of the same flush do not make it cheaper, so it cannot pass its `written_bytes` limit.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06501_${CLICKHOUSE_DATABASE}"
Q="quota_06501_${CLICKHOUSE_DATABASE}"
LU="lc_user_06501_${CLICKHOUSE_DATABASE}"
LQ="lc_quota_06501_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${LQ}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${LU}"
}
cleanup

# The inserts stay in the queue until the flush is forced: the timeout is long and not adaptive.
QUEUE_SETTINGS="async_insert=1&wait_for_async_insert=0&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_min_ms=600000&async_insert_busy_timeout_max_ms=600000"

echo "scalar subquery reading the source"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "INSERT INTO src SELECT number FROM numbers(10)"
# The view has no `SQL SECURITY`, so it runs as the user who inserts, with the quota of that user.
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv TO dst AS SELECT x + (SELECT sum(x) FROM src) AS x FROM src"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} KEYED BY client_key FOR INTERVAL 100 YEAR MAX read_rows = 1 TO ${U}"

URL="${CLICKHOUSE_URL}&user=${U}&${QUEUE_SETTINGS}"
for batch in 1 2 3
do
    for key in a b
    do
        ${CLICKHOUSE_CURL} -sS "${URL}&quota_key=${key}&query=INSERT+INTO+src+FORMAT+JSONEachRow" -d '{"x":1}{"x":2}'
    done
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE src" 2>&1 | grep -v -F 'QUOTA_EXCEEDED'
    ${CLICKHOUSE_CLIENT} -q "SELECT 'batch ${batch}, rows:', count() FROM dst"
    reads=$(${CLICKHOUSE_CLIENT} -q "SELECT groupArray(read_rows) FROM (SELECT read_rows FROM system.quotas_usage WHERE quota_name = '${Q}' AND quota_key IN ('a', 'b') ORDER BY quota_key)")
    [ "${batch}" = 1 ] && first_reads="${reads}"
    # Both buckets are charged by the first flush, and their reads do not grow after it.
    ${CLICKHOUSE_CLIENT} -q "SELECT 'batch ${batch}, reads:', length(${reads}) = 2 AND arrayAll(r -> r > 0, ${reads}), ${reads} = ${first_reads}"
done

echo "LowCardinality written_bytes"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE lc (x LowCardinality(String)) ENGINE = Memory"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${LU}"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.lc TO ${LU}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${LQ} KEYED BY client_key FOR INTERVAL 100 YEAR MAX written_bytes = 32 TO ${LU}"

LC_URL="${CLICKHOUSE_URL}&user=${LU}&${QUEUE_SETTINGS}&query=INSERT+INTO+lc+FORMAT+Values"
${CLICKHOUSE_CURL} -sS "${LC_URL}&quota_key=a" --data-binary "('xxxxxxxxxx')"
# 20 rows of the same value: the parsed column is larger than the limit, even though its dictionary is that of `a`.
payload=$(printf "('xxxxxxxxxx')%.0s," {1..20})
${CLICKHOUSE_CURL} -sS "${LC_URL}&quota_key=b" --data-binary "${payload%,}"
${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE lc" 2>&1 | grep -v -F 'QUOTA_EXCEEDED'
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count() FROM lc"
${CLICKHOUSE_CLIENT} -q "SELECT quota_key, written_rows, written_bytes > 32 FROM system.quotas_usage WHERE quota_name = '${LQ}' AND quota_key IN ('a', 'b') ORDER BY quota_key"

cleanup
