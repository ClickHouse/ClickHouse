#!/usr/bin/env bash
# The profile events a remote server increments while it finishes a query (`QueryTimeMicroseconds` and friends,
# incremented when the query is logged) are reported to the initiator and charged to its quotas as well.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_05449_${CLICKHOUSE_DATABASE}"
Q="quota_05449_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${U}"
# `cluster` checks the access of the initiating user to the table, unlike `remote` with credentials.
${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON system.one TO ${U}"
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} FOR INTERVAL 100 year MAX SelectQueryTimeMicroseconds = 1000000000000 TO ${U}"

# The remote server runs the query as `default`, the user of the cluster in the server config, not under the quota:
# a connection of the server to itself is refused when it authenticates with credentials from the query as a user
# other than the user of the query, and as the user of the quota the remote server would charge it itself.
# With `prefer_localhost_replica = 0` the query goes over the network even to the local replica of `test_shard_localhost`.
# Both the initiator and the remote server run for at least half a second, so their times add up to at least a second.
${CLICKHOUSE_CLIENT} --prefer_localhost_replica 0 --user "${U}" -q "SELECT sleep(0.5) FROM cluster('test_shard_localhost', system.one) FORMAT Null"
${CLICKHOUSE_CLIENT} -q "SELECT profile_events['SelectQueryTimeMicroseconds'] >= 1000000 FROM system.quotas_usage WHERE quota_name = '${Q}'"

cleanup
