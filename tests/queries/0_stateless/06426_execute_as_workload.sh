#!/usr/bin/env bash
# Tags: no-parallel
# no-parallel: the CPU resource schedules the threads of every query on the server

# The statement of `EXECUTE AS` is scheduled in the workload of the target user, not in the one of the impersonating user

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CPU="cpu_06426"
QUERY="query_06426"
ALL="all_06426"
LOW="low_06426"
OUTER_USER="outer_${CLICKHOUSE_DATABASE}"
TARGET_USER="target_${CLICKHOUSE_DATABASE}"
PROFILE="profile_${CLICKHOUSE_DATABASE}"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS ${OUTER_USER}, ${TARGET_USER}"
    $CLICKHOUSE_CLIENT -q "DROP SETTINGS PROFILE IF EXISTS ${PROFILE}"
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $LOW"
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $ALL"
    $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS $CPU"
    $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS $QUERY"
}

cleanup
trap cleanup EXIT TERM

$CLICKHOUSE_CLIENT -m -q "
    CREATE RESOURCE $CPU (MASTER THREAD, WORKER THREAD);
    CREATE RESOURCE $QUERY (QUERY);
    CREATE WORKLOAD $ALL;
    CREATE WORKLOAD $LOW IN $ALL;
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x AS SELECT number FROM numbers(1000);
    CREATE USER ${OUTER_USER}, ${TARGET_USER};
    GRANT IMPERSONATE ON ${TARGET_USER} TO ${OUTER_USER};
    GRANT SELECT ON ${CLICKHOUSE_DATABASE}.t TO ${TARGET_USER};
"

# The query slots admitted and the CPU slots granted in the workload `low`
function low_requests()
{
    $CLICKHOUSE_CLIENT -q "
        SELECT
            (SELECT admits FROM system.scheduler WHERE resource = '$QUERY' AND path = '/$ALL/$LOW/queue'),
            (SELECT dequeued_requests FROM system.scheduler WHERE resource = '$CPU' AND path = '/$ALL/$LOW/queue')"
}

# Prints whether the statement got a query slot and CPU slots in the workload `low`
function execute_as_target()
{
    read -r slots_before cpu_before <<< "$(low_requests)"
    $CLICKHOUSE_CLIENT --user "${OUTER_USER}" -q "EXECUTE AS ${TARGET_USER} SELECT count() FROM ${CLICKHOUSE_DATABASE}.t $1" >/dev/null
    read -r slots_after cpu_after <<< "$(low_requests)"
    echo "query slot: $((slots_after > slots_before)), cpu: $((cpu_after > cpu_before))"
}

echo "--- the default workload"
execute_as_target ""

echo "--- the workload in the SETTINGS clause of the statement"
execute_as_target "SETTINGS workload = '$LOW'"

echo "--- the workload in the settings profile of the target user"
$CLICKHOUSE_CLIENT -q "CREATE SETTINGS PROFILE ${PROFILE} SETTINGS workload = '$LOW' TO ${TARGET_USER}"
execute_as_target ""
