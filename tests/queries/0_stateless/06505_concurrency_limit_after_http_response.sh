#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: the failpoint is global

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

FAILPOINT=completed_pipeline_pause_before_teardown
USER="user_${CLICKHOUSE_TEST_UNIQUE_NAME}"
QUERY_ID="completed_pipeline_pause_failpoint_${CLICKHOUSE_TEST_UNIQUE_NAME}"
URL="${CLICKHOUSE_URL}&user=${USER}&max_concurrent_queries_for_user=1&max_concurrent_queries_for_all_users=0"

function cleanup()
{
    $CLICKHOUSE_CLIENT -m --query "
        SYSTEM DISABLE FAILPOINT $FAILPOINT;
        DROP USER IF EXISTS $USER;
    "
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -m --query "
    CREATE TABLE t (x UInt8) ENGINE = Null;
    CREATE USER $USER IDENTIFIED WITH no_password;
    GRANT INSERT ON ${CLICKHOUSE_DATABASE}.t TO $USER;
    SYSTEM ENABLE FAILPOINT $FAILPOINT;
"

# The client gets the whole response, and then the query is paused before it leaves the process list.
${CLICKHOUSE_CURL} -sS "${URL}&query_id=${QUERY_ID}" -d 'INSERT INTO t SELECT 1'
$CLICKHOUSE_CLIENT --query "SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE"
$CLICKHOUSE_CLIENT --query "SELECT 'in the process list', count() FROM system.processes WHERE query_id = '$QUERY_ID'"

# The next query of the same user is not refused.
${CLICKHOUSE_CURL} -sS "${URL}" -d "SELECT 'next query'"
