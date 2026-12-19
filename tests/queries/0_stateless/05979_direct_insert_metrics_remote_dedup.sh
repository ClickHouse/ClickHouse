#!/usr/bin/env bash
# The split insert counters `DirectInserted*` / `MaterializedViewInserted*` of a distributed `INSERT` are charged
# to quotas over profile events once: the rows received by the remote server were already counted by the sender.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_05979_${CLICKHOUSE_DATABASE}"
Q="quota_05979_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS mv_05979"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS dst_05979"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS src_05979"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS plain_05979"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${U}"

QUOTA_EVENTS="InsertedRows = 1000000, DirectInsertedRows = 1000000, MaterializedViewInsertedRows = 1000000"
SELECT_USAGE="SELECT profile_events['InsertedRows'], profile_events['DirectInsertedRows'], profile_events['MaterializedViewInsertedRows'] FROM system.quotas_usage WHERE quota_name = '${Q}'"

# 127.0.0.2 is not a local address of the server, so the insert goes through `RemoteInserter`.
echo "-- no materialized views"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE plain_05979 (k UInt32) ENGINE = MergeTree ORDER BY k"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT, SELECT ON ${CLICKHOUSE_DATABASE}.plain_05979 TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} FOR INTERVAL 100 year MAX ${QUOTA_EVENTS} TO ${U}"
${CLICKHOUSE_CLIENT} --user "${U}" --async_insert 0 -q "INSERT INTO FUNCTION remote('127.0.0.2', ${CLICKHOUSE_DATABASE}.plain_05979) VALUES (1), (2), (3)"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM plain_05979"
# 3 rows, each counted once, all of them direct.
${CLICKHOUSE_CLIENT} -q "${SELECT_USAGE}"
${CLICKHOUSE_CLIENT} -q "DROP QUOTA ${Q}"

echo "-- a materialized view on the remote server"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE src_05979 (k UInt32) ENGINE = MergeTree ORDER BY k"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst_05979 (k UInt32) ENGINE = MergeTree ORDER BY k"
${CLICKHOUSE_CLIENT} -q "CREATE MATERIALIZED VIEW mv_05979 TO dst_05979 AS SELECT k FROM src_05979"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT, SELECT ON ${CLICKHOUSE_DATABASE}.src_05979 TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} FOR INTERVAL 100 year MAX ${QUOTA_EVENTS} TO ${U}"
${CLICKHOUSE_CLIENT} --user "${U}" --async_insert 0 -q "INSERT INTO FUNCTION remote('127.0.0.2', ${CLICKHOUSE_DATABASE}.src_05979) VALUES (1), (2)"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM dst_05979"
# 2 direct rows into `src_05979` and 2 rows written by the view into `dst_05979`.
${CLICKHOUSE_CLIENT} -q "${SELECT_USAGE}"

cleanup
