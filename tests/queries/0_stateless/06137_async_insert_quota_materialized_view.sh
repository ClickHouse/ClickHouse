#!/usr/bin/env bash
# What the materialized views of an asynchronous insert write is charged to the quota of the query that submitted
# the insert, in the bucket of its client, as it is for a synchronous insert. The flush of asynchronous inserts has
# no quota of its own: it writes the data of clients with different buckets at once.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06137_${CLICKHOUSE_DATABASE}"
Q="quota_06137_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_even (x UInt64) ENGINE = MergeTree ORDER BY x"
# The view has no `SQL SECURITY`, so it runs as the user who inserts, with the rights and the quota of that user.
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv TO t_even AS SELECT x FROM t WHERE x % 2 = 0"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.* TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} KEYED BY client_key FOR INTERVAL 100 YEAR MAX written_rows = 6 TO ${U}"

# $1 - quota key, $2 - async_insert, $3 - data
insert()
{
    local out
    out=$(${CLICKHOUSE_CLIENT} --user "${U}" --quota_key "$1" --async_insert "$2" --wait_for_async_insert 1 -q "INSERT INTO t VALUES $3" 2>&1)
    if [ -z "${out}" ]
    then
        echo 'inserted'
    else
        echo "${out}" | grep -o -m1 'QUOTA_EXCEEDED' || echo "${out}"
    fi
}

echo "asynchronous: 4 rows into the table and 2 rows into the view"
insert a 1 "(1), (2), (3), (4)"
echo "synchronous: the same"
insert s 0 "(1), (2), (3), (4)"

echo "the key, written_rows, written_bytes"
${CLICKHOUSE_CLIENT} -q "SELECT quota_key, written_rows, written_bytes FROM system.quotas_usage WHERE quota_name = '${Q}' AND quota_key IN ('a', 's') ORDER BY ALL"

echo "the rows of the view count: one more row exceeds the limit of 6 rows"
insert a 1 "(5)"
insert s 0 "(5)"
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', (SELECT count() FROM t), (SELECT count() FROM t_even)"

cleanup
