#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: needs the streaming exchange and the workers of the stateless worker configuration.

# The rows and bytes read by a distributed plan are those its tasks read; the rows the exchanges carry
# between the tasks are not read again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

DP="make_distributed_plan = 1, enable_parallel_replicas = 0, max_rows_to_group_by = 0, distributed_plan_fallback_to_local_execution = 0"

function read_stats()
{
    $CLICKHOUSE_CLIENT --query "$1 FORMAT JSON SETTINGS $2" | grep -oE '"(rows|bytes)_read": [0-9]+' | paste -sd ' '
}

for query in "SELECT count() FROM numbers(7)" "SELECT number FROM numbers(12)" "SELECT number % 10 AS g, count() FROM numbers(1000) GROUP BY g"
do
    echo "$query"
    read_stats "$query" "make_distributed_plan = 0"
    read_stats "$query" "$DP"
    read_stats "$query" "$DP, distributed_plan_force_shuffle_aggregation = 1"
    read_stats "$query" "$DP, distributed_plan_execute_locally = 1"
    read_stats "$query" "$DP, distributed_plan_force_exchange_kind = 'Persisted'"
done
