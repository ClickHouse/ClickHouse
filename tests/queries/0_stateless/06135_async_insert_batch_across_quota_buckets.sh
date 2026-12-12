#!/usr/bin/env bash
# Asynchronous inserts of clients with different quota buckets (different forwarded addresses, quota keys, normalized
# query hashes) are written by one flush, as one part, and every insert is charged to the bucket of its own client.
# They used to be flushed separately, one part per bucket, so a table with many clients got `TOO_MANY_PARTS`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06135_${CLICKHOUSE_DATABASE}"
Q="quota_06135_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}_address, ${Q}_key, ${Q}_hash, ${Q}_events"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${U}"
# All the quotas govern the user at once, and each of them has its own buckets.
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q}_address KEYED BY forwarded_ip_address FOR INTERVAL 100 YEAR MAX written_rows = 1000000, written_bytes = 1000000 TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q}_key KEYED BY client_key FOR INTERVAL 100 YEAR MAX written_rows = 1000000, written_bytes = 1000000 TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q}_hash KEYED BY normalized_query_hash FOR INTERVAL 100 YEAR MAX written_rows = 1000000, written_bytes = 1000000 TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q}_events KEYED BY client_key FOR INTERVAL 100 YEAR MAX InsertedRows = 1000000, AsyncInsertFlush = 1000000, FailedAsyncInsertQuery = 1000000 TO ${U}"

# The inserts stay in the queue until the flush is forced: the timeout is long and not adaptive.
URL="${CLICKHOUSE_URL}&user=${U}&async_insert=1&wait_for_async_insert=0&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_min_ms=600000&async_insert_busy_timeout_max_ms=600000"

# Another test may flush the whole queue (`SYSTEM FLUSH ASYNC INSERT QUEUE` without a table) between the inserts below,
# and then they do not get into one flush. So the inserts are repeated, into a new table and with new buckets, until
# one flush gets all of them: what is checked is that different buckets do not prevent that.
for attempt in $(seq 1 30)
do
    T="t_${attempt}"
    ${CLICKHOUSE_CLIENT} -q "CREATE TABLE ${T} (x UInt64) ENGINE = MergeTree ORDER BY x"

    # The two spellings of the statement are one statement for the queue, but have different normalized query hashes.
    ${CLICKHOUSE_CURL} -sS -H "X-Forwarded-For: 10.${attempt}.0.1" "${URL}&quota_key=a_${attempt}&query=INSERT+INTO+${T}+FORMAT+JSONEachRow" -d '{"x":1}'
    ${CLICKHOUSE_CURL} -sS -H "X-Forwarded-For: 10.${attempt}.0.2" "${URL}&quota_key=a_${attempt}&query=INSERT+INTO+${T}+FORMAT+JSONEachRow" -d '{"x":2} {"x":3}'
    ${CLICKHOUSE_CURL} -sS -H "X-Forwarded-For: 10.${attempt}.0.1" "${URL}&quota_key=b_${attempt}&query=insert+into+${T}+format+JSONEachRow" -d '{"x":4} {"x":5} {"x":6} {"x":7} {"x":8}'
    # This one fails to be parsed on flush.
    ${CLICKHOUSE_CURL} -sS -H "X-Forwarded-For: 10.${attempt}.0.3" "${URL}&quota_key=c_${attempt}&query=insert+into+${T}+format+JSONEachRow" -d '{"x":"not a number"}'

    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE ${T}"

    parts=$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '${T}' AND active")
    [ "${parts}" = 1 ] && break
done

echo "parts: ${parts}"
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count(), sum(x) FROM ${T}"

echo "by forwarded address: the last octet, written_rows, written_bytes"
${CLICKHOUSE_CLIENT} -q "
    SELECT splitByChar('.', quota_key)[4], written_rows, written_bytes
    FROM system.quotas_usage
    WHERE quota_name = '${Q}_address' AND quota_key LIKE '10.${attempt}.0.%'
    ORDER BY ALL"

echo "by quota key: the key, written_rows, written_bytes"
${CLICKHOUSE_CLIENT} -q "
    SELECT splitByChar('_', quota_key)[1], written_rows, written_bytes
    FROM system.quotas_usage
    WHERE quota_name = '${Q}_key' AND quota_key LIKE '%\\\\_${attempt}'
    ORDER BY ALL"

# The buckets of all the attempts and of the other statements of the user are here as well, so only the ones with the rows
# of the last attempt are shown: every attempt writes into its own table, so it has its own normalized query hashes.
echo "by normalized query hash: written_rows, written_bytes"
${CLICKHOUSE_CLIENT} -q "
    SELECT written_rows, written_bytes
    FROM system.quotas_usage
    WHERE quota_name = '${Q}_hash' AND quota_key IN (
        toString(normalizedQueryHash('INSERT INTO ${T} FORMAT JSONEachRow')),
        toString(normalizedQueryHash('insert into ${T} format JSONEachRow')))
    ORDER BY ALL"

# The events of the flush are shared in proportion to the rows, and a failure is charged to the query that failed.
echo "by quota key: the key, InsertedRows, AsyncInsertFlush, FailedAsyncInsertQuery"
${CLICKHOUSE_CLIENT} -q "
    SELECT splitByChar('_', quota_key)[1], profile_events['InsertedRows'], profile_events['AsyncInsertFlush'], profile_events['FailedAsyncInsertQuery']
    FROM system.quotas_usage
    WHERE quota_name = '${Q}_events' AND quota_key LIKE '%\\\\_${attempt}'
    ORDER BY ALL"

cleanup
