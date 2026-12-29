#!/usr/bin/env bash
# Tags: atomic-database

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The secondary queries of a scheduled refresh must be reported as internal, like the refresh itself.

LOG_COMMENT="refresh of $CLICKHOUSE_DATABASE.rmv"

# The remote query runs until the refresh is cancelled, to be seen in system.processes.
$CLICKHOUSE_CLIENT --query "
CREATE MATERIALIZED VIEW rmv REFRESH EVERY 1 YEAR APPEND (x UInt8) ENGINE = Memory EMPTY
AS SELECT sleepEachRow(1) AS x FROM remote('127.0.0.2', numbers(600))
SETTINGS prefer_localhost_replica = 0, max_block_size = 1"

$CLICKHOUSE_CLIENT --query "SYSTEM REFRESH VIEW rmv"

while clickhouse_test_time_left; do
    in_flight=$($CLICKHOUSE_CLIENT --query "
        SELECT DISTINCT is_internal FROM system.processes
        WHERE NOT is_initial_query AND read_rows > 0 AND Settings['log_comment'] = '$LOG_COMMENT'")
    [[ -n "$in_flight" ]] && break
    sleep 0.1
done
echo "processes: $in_flight"

$CLICKHOUSE_CLIENT --query "SYSTEM CANCEL VIEW rmv"
$CLICKHOUSE_CLIENT --query "SYSTEM WAIT VIEW rmv" >/dev/null 2>&1

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT --query "
SELECT DISTINCT 'query_log:', is_internal FROM system.query_log
WHERE event_date >= yesterday() AND type = 'QueryStart' AND NOT is_initial_query AND log_comment = '$LOG_COMMENT'
    AND current_database IN ['default', currentDatabase()]
FORMAT TSVRaw" | tr '\t' ' '

$CLICKHOUSE_CLIENT --query "DROP VIEW rmv"
