#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the streaming exchange of the stateless worker configuration.
# A distributed-plan query that succeeds must not record QUERY_WAS_CANCELLED in system.errors
# when its tasks release their already paired exchange connections.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `max_rows_to_group_by` because the CI profile sets it and `make_distributed_plan` rejects an
# aggregation with a row limit; `distributed_plan_fallback_to_local_execution` so a plan that
# cannot be distributed fails instead of running in-process.
SETTINGS="make_distributed_plan = 1, enable_parallel_replicas = 0, distributed_plan_execute_locally = 0,
    distributed_plan_fallback_to_local_execution = 0, distributed_plan_force_exchange_kind = 'Streaming',
    distributed_plan_default_reader_bucket_count = 4, max_rows_to_group_by = 0"

$CLICKHOUSE_CLIENT -q "CREATE TABLE t_dp_no_cancel (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k"
$CLICKHOUSE_CLIENT -q "INSERT INTO t_dp_no_cancel SELECT number, number FROM numbers(100000)"

function check()
{
    local name=$1 query=$2 query_id
    query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_${name}_$(random_str 8)"
    $CLICKHOUSE_CLIENT --query_id "$query_id" -q "$query SETTINGS $SETTINGS FORMAT Null"

    # system.errors keeps only the query id of the latest error of a code, so read it right away.
    # Other tests running in parallel can only overwrite it, never make it point at this query.
    local last
    last=$($CLICKHOUSE_CLIENT -q "SELECT query_id FROM system.errors WHERE name = 'QUERY_WAS_CANCELLED' AND NOT remote")

    $CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
    # Remote task rows carry the worker's `current_database`, so only the initiator's row is filtered by it.
    # The second column checks that the query really ran as remote tasks, the third that none of
    # its tasks (nor the initiator) recorded the latest QUERY_WAS_CANCELLED.
    $CLICKHOUSE_CLIENT -q "
        SELECT '$name',
            countIf(type = 'QueryFinish' AND is_initial_query AND current_database = currentDatabase()) = 1
                AND countIf(type = 'QueryFinish' AND NOT is_initial_query) > 0,
            countIf(query_id = '$last') > 0
        FROM system.query_log
        WHERE event_date >= yesterday() AND event_time >= now() - 600 AND initial_query_id = '$query_id'
        SETTINGS max_rows_to_read = 0, enable_parallel_replicas = 0, automatic_parallel_replicas_mode = 0"
}

check sum "SELECT sum(cityHash64(v)) FROM t_dp_no_cancel"
check in_subquery "SELECT count() FROM t_dp_no_cancel WHERE k IN (SELECT k FROM t_dp_no_cancel WHERE v % 3 = 0)"

$CLICKHOUSE_CLIENT -q "DROP TABLE t_dp_no_cancel"
