#!/usr/bin/env bash
# Remote servers report profile events, charged to quotas by the initiator, even if `send_profile_events = 0` is in the
# `SETTINGS` of a query they run as is, or it fails there. A constraint of the remote user is covered in `test_quota`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_05450_${CLICKHOUSE_DATABASE}"
Q="quota_05450_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS src_05450"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS dst_05450"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS dst_constraint_05450"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"

${CLICKHOUSE_CLIENT} -q "CREATE TABLE src_05450 (a UInt32) ENGINE = MergeTree ORDER BY a"
${CLICKHOUSE_CLIENT} -q "INSERT INTO src_05450 SELECT number FROM numbers(10)"
${CLICKHOUSE_CLIENT} -q "OPTIMIZE TABLE src_05450 FINAL"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst_05450 (a UInt32) ENGINE = MergeTree ORDER BY a"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst_constraint_05450 (a UInt32, CONSTRAINT c CHECK a >= 100) ENGINE = MergeTree ORDER BY a"

${CLICKHOUSE_CLIENT} -q "GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.src_05450 TO ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT, SELECT ON ${CLICKHOUSE_DATABASE}.dst_05450 TO ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT, SELECT ON ${CLICKHOUSE_DATABASE}.dst_constraint_05450 TO ${U}"

# The quota is assigned only to the initiating user, so only the reports of the remote server charge it.
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} FOR INTERVAL 100 year MAX SelectedParts = 1000, MergeTreeDataWriterRows = 1000 TO ${U}"

usage()
{
    ${CLICKHOUSE_CLIENT} -q "SELECT profile_events['SelectedParts'], profile_events['MergeTreeDataWriterRows'] FROM system.quotas_usage WHERE quota_name = '${Q}'"
}

# A cluster of the server config runs the remote queries as `default`, outside the quota. With
# `prefer_localhost_replica = 0` the tables are read and written by the remote server only.
REMOTE_SRC="cluster('test_shard_localhost', ${CLICKHOUSE_DATABASE}.src_05450)"
REMOTE_DST="cluster('test_shard_localhost', ${CLICKHOUSE_DATABASE}.dst_05450)"
REMOTE_DST_CONSTRAINT="cluster('test_shard_localhost', ${CLICKHOUSE_DATABASE}.dst_constraint_05450)"

echo "SETTINGS clause of an INSERT SELECT executed on the remote server"
${CLICKHOUSE_CLIENT} --user "${U}" -q "INSERT INTO FUNCTION ${REMOTE_DST} SELECT * FROM ${REMOTE_SRC}
    SETTINGS parallel_distributed_insert_select = 2, prefer_localhost_replica = 0, send_profile_events = 0"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM dst_05450"
usage

echo "failed INSERT SELECT executed on the remote server"
${CLICKHOUSE_CLIENT} --user "${U}" -q "INSERT INTO FUNCTION ${REMOTE_DST_CONSTRAINT} SELECT * FROM ${REMOTE_SRC}
    SETTINGS parallel_distributed_insert_select = 2, prefer_localhost_replica = 0" 2>&1 | grep -o -m1 "VIOLATED_CONSTRAINT"
${CLICKHOUSE_CLIENT} -q "SELECT count() FROM dst_constraint_05450"
usage

cleanup
