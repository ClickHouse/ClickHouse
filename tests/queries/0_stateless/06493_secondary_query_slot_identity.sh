#!/usr/bin/env bash
# Tags: no-parallel
# - no-parallel: the `QUERY` resource is a singleton shared by the whole server

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

root_workload=all_$CLICKHOUSE_TEST_UNIQUE_NAME
workload=w_$CLICKHOUSE_TEST_UNIQUE_NAME
other_workload=ow_$CLICKHOUSE_TEST_UNIQUE_NAME
resource=r_$CLICKHOUSE_TEST_UNIQUE_NAME
user=u_$CLICKHOUSE_TEST_UNIQUE_NAME
other_user=o_$CLICKHOUSE_TEST_UNIQUE_NAME
query_id=${CLICKHOUSE_TEST_UNIQUE_NAME}_same
address=127.0.0.1:$CLICKHOUSE_PORT_TCP

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "KILL QUERY WHERE initial_query_id LIKE '$CLICKHOUSE_TEST_UNIQUE_NAME%' SYNC" >& /dev/null
    wait
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $workload" >& /dev/null
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $other_workload" >& /dev/null
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $root_workload" >& /dev/null
    $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS $resource" >& /dev/null
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $user, $other_user" >& /dev/null
}
trap cleanup EXIT

function wait_for_query()
{
    while [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE initial_query_id = '$1' AND query_kind = 'Select'") == 0 ]]; do
        sleep 0.1
    done
}

# The start of a query is logged only after the query appears in `system.processes`
function get_start_time()
{
    local start_time
    while [[ -z $start_time ]]; do
        $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
        start_time=$($CLICKHOUSE_CLIENT -q "
            SELECT toUnixTimestamp64Micro(initial_query_start_time_microseconds) FROM system.query_log
            WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query_id = '$1' AND type = 'QueryStart'")
        [[ -z $start_time ]] && sleep 0.1
    done
    echo "$start_time"
}

# Arguments: user, query kind, initial query id, start time of the initial query, query id, workload, query
function send_query()
{
    python3 "$CUR_DIR"/06493_secondary_query_slot_identity.python "$@"
}

$CLICKHOUSE_CLIENT -nm -q "
CREATE USER $user;
CREATE USER $other_user;
GRANT SELECT ON system.one TO $user, $other_user;
GRANT CREATE TEMPORARY TABLE ON *.* TO $user, $other_user;
GRANT READ ON REMOTE TO $user, $other_user;
CREATE RESOURCE $resource (QUERY);
CREATE WORKLOAD $root_workload;
CREATE WORKLOAD $workload IN $root_workload SETTINGS max_concurrent_queries = 1;
CREATE WORKLOAD $other_workload IN $root_workload SETTINGS max_concurrent_queries = 1;
"

echo "A secondary query that arrives as another user shares the slot of its query"
$CLICKHOUSE_CLIENT --workload "$workload" --prefer_localhost_replica 0 --workload_admission_timeout_ms 10000 \
    -q "SELECT dummy FROM remote('$address', system.one, '$user')"
$CLICKHOUSE_CLIENT --user "$user" --workload "$workload" --prefer_localhost_replica 0 --workload_admission_timeout_ms 10000 \
    -q "SELECT dummy FROM remote('$address', system.one)"

echo "Queries with the same query id from two initiators do not share a slot"
$CLICKHOUSE_LOCAL --query_id "$query_id" \
    -q "SELECT sum(x) FROM remote('$address', view(SELECT sleepEachRow(1) AS x FROM numbers(60))) FORMAT Null SETTINGS workload = '$workload', max_block_size = 1" >& /dev/null &
wait_for_query "$query_id"
$CLICKHOUSE_LOCAL --query_id "$query_id" \
    -q "SELECT dummy FROM remote('$address', system.one) SETTINGS workload = '$workload', workload_admission_timeout_ms = 500" 2>&1 | grep -o -m1 "QUERY_SLOT_ACQUISITION_TIMEOUT"
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE initial_query_id = '$query_id' SYNC" >& /dev/null
wait

echo "A client that knows the identity of a query of another user does not share its slot"
victim=${CLICKHOUSE_TEST_UNIQUE_NAME}_victim
$CLICKHOUSE_CLIENT --query_id "$victim" --workload "$workload" --max_block_size 1 \
    -q "SELECT sum(sleepEachRow(1)) FROM numbers(60) FORMAT Null" >& /dev/null &
wait_for_query "$victim"
start_time=$(get_start_time "$victim")
send_query "$other_user" secondary "$victim" "$start_time" "${CLICKHOUSE_TEST_UNIQUE_NAME}_forged" "$workload" "SELECT 1"
send_query default secondary "$victim" "$start_time" "${CLICKHOUSE_TEST_UNIQUE_NAME}_same_user" "$workload" "SELECT 1"
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE initial_query_id = '$victim' SYNC" >& /dev/null
wait

echo "A client does not pass off its query as a part of the query of another user through a connection of the server"
victim=${CLICKHOUSE_TEST_UNIQUE_NAME}_remote_victim
$CLICKHOUSE_CLIENT --user "$user" --query_id "$victim" --workload "$workload" --max_block_size 1 --prefer_localhost_replica 0 \
    -q "SELECT sum(x) FROM remote('$address', view(SELECT sleepEachRow(1) AS x FROM numbers(60))) FORMAT Null" >& /dev/null &
while [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE initial_query_id = '$victim' AND NOT is_initial_query") == 0 ]]; do
    sleep 0.1
done
start_time=$(get_start_time "$victim")
# The forged query takes the only slot of its workload, and its remote part cannot use the slot of the victim instead
send_query "$other_user" secondary "$victim" "$start_time" "${CLICKHOUSE_TEST_UNIQUE_NAME}_forwarded" "$other_workload" \
    "SELECT (SELECT dummy FROM remote('$address', system.one)) SETTINGS prefer_localhost_replica = 0"
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE initial_query_id = '$victim' SYNC" >& /dev/null
wait

echo "A client does not choose the start time of an initial query"
initial=${CLICKHOUSE_TEST_UNIQUE_NAME}_initial
send_query "$other_user" initial "$initial" 1700000000000000 "$initial" "$workload" "SELECT 1"
$CLICKHOUSE_CLIENT -q "
    SYSTEM FLUSH LOGS query_log;
    SELECT DISTINCT initial_query_start_time_microseconds = query_start_time_microseconds FROM system.query_log
    WHERE event_date >= yesterday() AND query_id = '$initial'"
