#!/usr/bin/env bash
# What the materialized views of an asynchronous insert read (here, a scalar subquery of a view that runs as the user
# who inserts) is charged to the `read_rows` quota of the query that submitted the insert, in the bucket of its client.
# If all the inserts of a flush belong to one bucket, the reads are checked against its limit, as for a synchronous
# insert. If a flush carries the inserts of several buckets, the reads are shared among them in proportion to the rows.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06155_${CLICKHOUSE_DATABASE}"
Q="quota_06155_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}_small, ${Q}_large"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x"
# The view has no `SQL SECURITY`, so it runs as the user who inserts, with the quota of that user.
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv TO dst AS SELECT x + (SELECT sum(number) FROM numbers(100)) AS x FROM src"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q}_small KEYED BY client_key FOR INTERVAL 100 YEAR MAX read_rows = 10 TO ${U}"

# $1 - quota key, $2 - async_insert
insert()
{
    local out
    out=$(${CLICKHOUSE_CLIENT} --user "${U}" --quota_key "$1" --async_insert "$2" --wait_for_async_insert 1 -q "INSERT INTO src VALUES (1)" 2>&1)
    if [ -z "${out}" ]
    then
        echo 'inserted'
    else
        echo "${out}" | grep -o -m1 'QUOTA_EXCEEDED' || echo "${out}"
    fi
}

echo "the scalar subquery exceeds the limit of 10 rows to read"
insert a 1
insert s 0
echo "the rows of the scalar subquery are charged in both cases"
${CLICKHOUSE_CLIENT} -q "
    SELECT count(), min(read_rows) >= 100
    FROM system.quotas_usage
    WHERE quota_name = '${Q}_small' AND quota_key IN ('a', 's')"
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', (SELECT count() FROM src), (SELECT count() FROM dst)"

${CLICKHOUSE_CLIENT} -q "DROP QUOTA ${Q}_small"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q}_large KEYED BY client_key FOR INTERVAL 100 YEAR MAX read_rows = 1000000 TO ${U}"

# The inserts stay in the queue until the flush is forced: the timeout is long and not adaptive.
URL="${CLICKHOUSE_URL}&user=${U}&async_insert=1&wait_for_async_insert=0&async_insert_use_adaptive_busy_timeout=0&async_insert_busy_timeout_min_ms=600000&async_insert_busy_timeout_max_ms=600000"

# Another test may flush the whole queue between the inserts below, and then they do not get into one flush. So the
# inserts are repeated, with new buckets, until one flush gets both of them.
for attempt in $(seq 1 30)
do
    ${CLICKHOUSE_CLIENT} -q "TRUNCATE TABLE src"
    ${CLICKHOUSE_CURL} -sS "${URL}&quota_key=b_${attempt}&query=INSERT+INTO+src+FORMAT+JSONEachRow" -d '{"x":1}'
    ${CLICKHOUSE_CURL} -sS "${URL}&quota_key=c_${attempt}&query=INSERT+INTO+src+FORMAT+JSONEachRow" -d '{"x":2} {"x":3} {"x":4}'
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH ASYNC INSERT QUEUE src"

    parts=$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'src' AND active")
    [ "${parts}" = 1 ] && break
done

echo "one flush for two buckets: both are charged, the one with more rows more"
${CLICKHOUSE_CLIENT} -q "
    SELECT
        countIf(read_rows > 0),
        anyIf(read_rows, quota_key = 'c_${attempt}') > anyIf(read_rows, quota_key = 'b_${attempt}'),
        sum(read_rows) >= 100
    FROM system.quotas_usage
    WHERE quota_name = '${Q}_large' AND quota_key IN ('b_${attempt}', 'c_${attempt}')"

cleanup
