#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# Tag no-parallel: the failpoint is global and would pause the shipped plans of other queries

# a shipped row policy filter on a column whose type changed before the plan was read is a regular error, not a logical one

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT tcp_handler_pause_before_query_plan_deserialization"
    $CLICKHOUSE_CLIENT -q "DROP ROW POLICY IF EXISTS p_06186 ON t_06186"
}
trap cleanup EXIT

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_06186;
    CREATE TABLE t_06186 (k UInt64, b UInt32) ENGINE = MergeTree ORDER BY k;
    INSERT INTO t_06186 VALUES (1, 1), (2, 2);
    CREATE ROW POLICY p_06186 ON t_06186 USING b + 1 = 2 TO ALL;
"

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT tcp_handler_pause_before_query_plan_deserialization"

$CLICKHOUSE_CLIENT -q "
    SELECT k FROM remote('127.0.0.2', currentDatabase(), t_06186)
    SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0
" 2>&1 | grep -o -m1 -E 'INCOMPATIBLE_COLUMNS|LOGICAL_ERROR' &
select_pid=$!

# the shard holds a plan built for b UInt32 and reads it after b became Int32
$CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT tcp_handler_pause_before_query_plan_deserialization PAUSE"
$CLICKHOUSE_CLIENT -q "ALTER TABLE t_06186 MODIFY COLUMN b Int32"
$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT tcp_handler_pause_before_query_plan_deserialization"

wait $select_pid

$CLICKHOUSE_CLIENT -q "SELECT k FROM remote('127.0.0.2', currentDatabase(), t_06186) SETTINGS serialize_query_plan = 1, prefer_localhost_replica = 0"

$CLICKHOUSE_CLIENT -q "DROP ROW POLICY p_06186 ON t_06186"
$CLICKHOUSE_CLIENT -q "DROP TABLE t_06186"
