#!/usr/bin/env bash
# Tags: no-parallel
# - no-parallel: the `QUERY` resource is a singleton shared by the whole server

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

workload=w_$CLICKHOUSE_TEST_UNIQUE_NAME
resource=r_$CLICKHOUSE_TEST_UNIQUE_NAME
user=u_$CLICKHOUSE_TEST_UNIQUE_NAME
query_id=${CLICKHOUSE_TEST_UNIQUE_NAME}_same
address=127.0.0.1:$CLICKHOUSE_PORT_TCP

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE initial_query_id = '$query_id' SYNC" >& /dev/null
    wait
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $workload" >& /dev/null
    $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS $resource" >& /dev/null
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $user" >& /dev/null
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -nm -q "
CREATE USER $user;
GRANT SELECT ON system.one TO $user;
CREATE RESOURCE $resource (QUERY);
CREATE WORKLOAD $workload SETTINGS max_concurrent_queries = 1;
"

echo "A secondary query of another user shares the slot of its query"
$CLICKHOUSE_CLIENT --workload "$workload" --prefer_localhost_replica 0 --workload_admission_timeout_ms 10000 \
    -q "SELECT dummy FROM remote('$address', system.one, '$user')"

echo "Queries with the same query id from two initiators do not share a slot"
$CLICKHOUSE_LOCAL --query_id "$query_id" \
    -q "SELECT sum(x) FROM remote('$address', view(SELECT sleepEachRow(1) AS x FROM numbers(60))) FORMAT Null SETTINGS workload = '$workload', max_block_size = 1" >& /dev/null &
while [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE initial_query_id = '$query_id' AND query_kind = 'Select'") == 0 ]]; do
    sleep 0.1
done
$CLICKHOUSE_LOCAL --query_id "$query_id" \
    -q "SELECT dummy FROM remote('$address', system.one) SETTINGS workload = '$workload', workload_admission_timeout_ms = 500" 2>&1 | grep -o -m1 "QUERY_SLOT_ACQUISITION_TIMEOUT"
