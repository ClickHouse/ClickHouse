#!/usr/bin/env bash
# The remote servers of a distributed query report their profile events to the initiator, which
# charges them to quotas over profile events, even when the user turns `send_profile_events` off:
# otherwise the setting would bypass the limits over events that happen only on the remote servers.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_05338_${CLICKHOUSE_DATABASE}"
Q="quota_05338_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
    ${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_05338"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE USER ${U} SETTINGS send_profile_events = 0"

# The remote server runs the query as `default`, the user of the cluster in the server config, not under the quota:
# a connection of the server to itself is refused when it authenticates with credentials from the query as a user
# other than the user of the query, and as the user of the quota the remote server would charge it itself.
# With `prefer_localhost_replica = 0` the query goes over the network even to the local replica of `test_shard_localhost`,
# and the table is read by the remote server only: the initiator selects no parts itself.
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_05338 (a UInt32) ENGINE = MergeTree ORDER BY a"
${CLICKHOUSE_CLIENT} -q "INSERT INTO t_05338 SELECT number FROM numbers(10)"
${CLICKHOUSE_CLIENT} -q "OPTIMIZE TABLE t_05338 FINAL"
${CLICKHOUSE_CLIENT} -q "GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${U}"
# With `serialize_query_plan` the initiator analyzes the remote table itself, under this user.
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t_05338 TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} FOR INTERVAL 100 year MAX SelectedParts = 1 TO ${U}"

# Off both in the user's profile and in the query itself.
${CLICKHOUSE_CLIENT} --prefer_localhost_replica 0 --user "${U}" -q "SELECT sum(a) FROM cluster('test_shard_localhost', ${CLICKHOUSE_DATABASE}.t_05338) SETTINGS send_profile_events = 0, use_statistics_for_sum_avg_aggregation = 0"
${CLICKHOUSE_CLIENT} -q "SELECT profile_events['SelectedParts'] FROM system.quotas_usage WHERE quota_name = '${Q}'"
${CLICKHOUSE_CLIENT} --prefer_localhost_replica 0 --user "${U}" -q "SELECT sum(a) FROM cluster('test_shard_localhost', ${CLICKHOUSE_DATABASE}.t_05338) SETTINGS send_profile_events = 0, use_statistics_for_sum_avg_aggregation = 0"
${CLICKHOUSE_CLIENT} --prefer_localhost_replica 0 --user "${U}" -q "SELECT sum(a) FROM cluster('test_shard_localhost', ${CLICKHOUSE_DATABASE}.t_05338) SETTINGS send_profile_events = 0, use_statistics_for_sum_avg_aggregation = 0" 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"
${CLICKHOUSE_CLIENT} -q "SELECT profile_events['SelectedParts'] FROM system.quotas_usage WHERE quota_name = '${Q}'"

cleanup
