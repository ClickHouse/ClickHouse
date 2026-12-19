#!/usr/bin/env bash
# The flush of asynchronous inserts into a remote storage sends the quota key of the inserts to the remote server, which
# charges its own quota by it, as for a synchronous insert. So the inserts with different quota keys are not batched
# together there, and every one is charged to the bucket of its own key on the remote server.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Quotas and users are server-global entities, so scope the names to this test's database.
U="user_06170_${CLICKHOUSE_DATABASE}"
Q="quota_06170_${CLICKHOUSE_DATABASE}"

cleanup()
{
    ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}"
    ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}"
}
cleanup

${CLICKHOUSE_CLIENT} -q "CREATE TABLE dst (x UInt64) ENGINE = MergeTree ORDER BY x"
${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}"
${CLICKHOUSE_CLIENT} -q "GRANT SELECT, INSERT ON ${CLICKHOUSE_DATABASE}.dst TO ${U}"
# Strictly keyed by the client key: a query without one is rejected with `QUOTA_REQUIRES_CLIENT_KEY`.
${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q} KEYED BY client_key FOR INTERVAL 100 YEAR MAX written_rows = 100 TO ${U}"

REMOTE="remote('127.0.0.2:${CLICKHOUSE_PORT_TCP}', '${CLICKHOUSE_DATABASE}', 'dst', '${U}', '')"
SETTINGS="async_insert = 1, wait_for_async_insert = 1, async_insert_use_adaptive_busy_timeout = 0, async_insert_busy_timeout_min_ms = 500, async_insert_busy_timeout_max_ms = 500"

${CLICKHOUSE_CLIENT} --quota_key a -q "INSERT INTO FUNCTION ${REMOTE} SETTINGS ${SETTINGS} VALUES (1)" &
${CLICKHOUSE_CLIENT} --quota_key b -q "INSERT INTO FUNCTION ${REMOTE} SETTINGS ${SETTINGS} VALUES (2), (3)" &
wait

${CLICKHOUSE_CLIENT} -q "SELECT 'rows:', count() FROM dst"
${CLICKHOUSE_CLIENT} -q "SELECT quota_key, written_rows FROM system.quotas_usage WHERE quota_name = '${Q}' AND quota_key != '' ORDER BY quota_key"

cleanup
