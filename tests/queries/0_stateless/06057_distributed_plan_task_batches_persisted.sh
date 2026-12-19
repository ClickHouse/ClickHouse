#!/usr/bin/env bash
# Each case runs a query locally, then distributed with persisted exchanges; the table shows how its tasks reached the workers:
# one `start_tasks` request per worker each time the coordinator hands the queued stages over. The streaming exchanges are in
# `05767_distributed_plan_task_batches_streaming`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./distributed_plan.lib
. "$CUR_DIR"/distributed_plan.lib

$CLICKHOUSE_CLIENT --query "CREATE TABLE t_task_batches (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY v"
$CLICKHOUSE_CLIENT --query "INSERT INTO t_task_batches SELECT number % 1000, number FROM numbers(100000)"

AGGREGATION="SELECT count(), sum(c) FROM (SELECT k, count() AS c FROM t_task_batches GROUP BY k)"
JOIN="SELECT count(), sum(a.k) FROM t_task_batches AS a INNER JOIN t_task_batches AS b ON a.v = b.v"
IN_SET="SELECT count() FROM t_task_batches WHERE v IN (SELECT number * 2 FROM numbers(50000))"

COMMON="distributed_plan_force_exchange_kind = 'Persisted', distributed_plan_default_reader_bucket_count = 4,
    distributed_plan_default_shuffle_join_bucket_count = 4"
run_case "aggregation" "$AGGREGATION" "$COMMON, distributed_plan_force_shuffle_aggregation = 1"
run_case "join" "$JOIN" "$COMMON, distributed_plan_max_rows_to_broadcast = 0"
run_case "set" "$IN_SET" "$COMMON"

echo "-- Every task is sent and runs (tasks = sent = ran), and the results equal local. A plan sends one request per worker"
echo "-- before each wait for producers and at the end."
echo "-- aggregation, a shuffle aggregation: $AGGREGATION"
echo "-- join, a shuffle join: $JOIN"
echo "-- set, an IN set: $IN_SET"
print_cases
