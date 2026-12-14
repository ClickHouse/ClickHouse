#!/usr/bin/env bash
# A materialized view with `SQL SECURITY NONE` reads in its own context, without the quota of the user who inserts.
# The flush of asynchronous inserts shares its process list element with that context, but must not charge the reads
# of the view to the quota of the inserts, as a synchronous insert does not either.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06171_${CLICKHOUSE_DATABASE}"
Q="quota_06171_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE TABLE src (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv TO dst SQL SECURITY NONE AS SELECT x + (SELECT sum(number) FROM numbers(100)) AS x FROM src"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.src TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} KEYED BY client_key FOR INTERVAL 100 YEAR MAX read_rows = 10 TO ${U}"

for async_insert in 0 1
do
    ${CLICKHOUSE_CLIENT} --user "${U}" --quota_key "key_${async_insert}" --async_insert "${async_insert}" --wait_for_async_insert 1 -q "INSERT INTO src VALUES (1)"
done

echo "the view writes a row for both inserts, and its reads are not charged to the quota of the user who inserts"
${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count() FROM dst"
${CLICKHOUSE_CLIENT} -q "SELECT quota_key, read_rows FROM system.quotas_usage WHERE quota_name = '${Q}' AND quota_key != '' ORDER BY quota_key"

cleanup
