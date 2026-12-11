#!/usr/bin/env bash
# Tags: no-parallel
# The singleton `MEMORY RESERVATION` resource is created and dropped by this test.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A hash join with a spill threshold checks the memory limits of the query's workload before it allocates its tables, and
# moves to disk when they do not fit.

workload=w_$CLICKHOUSE_TEST_UNIQUE_NAME

function cleanup()
{
  $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $workload" >& /dev/null || :
  $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS memory" >& /dev/null || :
}
trap cleanup EXIT

settings=(
  --workload "$workload"
  --max_threads 4
  --max_bytes_ratio_before_external_join 0
  --max_bytes_before_external_join 1Ti
  --query_plan_join_swap_table false
  --enable_join_runtime_filters 0
)
query="SELECT count(), sum(r.v) FROM (SELECT number AS k FROM numbers(1000)) AS l INNER JOIN (SELECT number AS k, number AS v FROM numbers_mt(10000000)) AS r ON l.k = r.k"

$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE RESOURCE memory (MEMORY RESERVATION)"

# The tables of the join do not fit under the hard limit: without the check the scheduler kills the query. The check
# also runs with the largest threshold.
$CLICKHOUSE_CLIENT -q "CREATE WORKLOAD $workload SETTINGS max_memory = '200Mi'"
$CLICKHOUSE_CLIENT "${settings[@]}" --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_hard" -q "$query SETTINGS max_bytes_before_external_join = 18446744073709551615"

# They fit under the hard limit, but not under the soft one: the scheduler would ask the join to spill.
$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '2Gi', max_memory_before_spill = '300Mi'"
$CLICKHOUSE_CLIENT "${settings[@]}" --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_soft" -q "$query"

# 10 thousand rows per key: their row-list nodes take about 100 MiB, which do not fit under the hard limit with the stored blocks.
$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '250Mi', max_memory_before_spill = '175Mi'"
$CLICKHOUSE_CLIENT "${settings[@]}" --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_repeated" -q "
SELECT count(), sum(r.v) FROM (SELECT number AS k FROM numbers(1000)) AS l
INNER JOIN (SELECT number % 1000 AS k, number AS v FROM numbers_mt(10000000)) AS r ON l.k = r.k"

# The query reserves the whole hard limit up front, and the tables of the join fit in what it reserved.
$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '256Mi', max_memory_before_spill = 0, max_memory_to_spill_ratio = 0"
$CLICKHOUSE_CLIENT "${settings[@]}" --reserve_memory 256Mi --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_reserved" -q "
SELECT count() FROM (SELECT number AS k FROM numbers(1000)) AS l INNER JOIN (SELECT number AS k FROM numbers(1000000)) AS r ON l.k = r.k"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
SELECT replaceOne(log_comment, '${CLICKHOUSE_TEST_UNIQUE_NAME}_', ''), ProfileEvents['JoinSpillingHashJoinSwitchedToGraceJoin'] > 0
FROM system.query_log
WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment LIKE '${CLICKHOUSE_TEST_UNIQUE_NAME}_%'
ORDER BY event_time_microseconds"

# The round of a `UInt8` key reserves nothing, as the map has all its cells, so the workload's allocation follows the
# query's memory when the build blocks are freed. The probe sleeps far longer than the wait, in left blocks of 100 rows, as
# the allocation is synced with the memory between two blocks.
$CLICKHOUSE_CLIENT -q "CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '500Mi', max_memory_before_spill = 0, max_memory_to_spill_ratio = 0"
query_id="${CLICKHOUSE_TEST_UNIQUE_NAME}_floor"
$CLICKHOUSE_CLIENT --workload "$workload" --query_id "$query_id" -q "
SELECT sum(sleepEachRow(0.01)) FROM (SELECT toUInt8(number % 256) AS k FROM numbers(100000) SETTINGS max_block_size = 100) AS l
LEFT SEMI JOIN (SELECT toUInt8(number % 256) AS k FROM numbers(10000000)) AS r USING (k)
SETTINGS max_threads = 1, max_block_size = 20000000, function_sleep_max_microseconds_per_block = 0,
    max_bytes_ratio_before_external_join = 0, max_bytes_before_external_join = '1Ti', query_plan_join_swap_table = 'false',
    enable_join_runtime_filters = 0, collect_hash_table_stats_during_joins = 0, min_joined_block_size_rows = 0,
    min_joined_block_size_bytes = 0" > /dev/null 2>&1 &
probe=$!

follows=0
deadline=$((SECONDS + 120))
while [ "$SECONDS" -lt "$deadline" ] && kill -0 "$probe" 2> /dev/null; do
  follows=$($CLICKHOUSE_CLIENT -q "
    SELECT (SELECT count() FROM system.processes
            WHERE query_id = '$query_id' AND ProfileEvents['HashJoinBuildRounds'] > 0 AND memory_usage < 10000000)
      * (SELECT count() FROM system.scheduler
         WHERE resource = 'memory' AND type = 'allocation_queue' AND path LIKE '/$workload/%' AND allocated < 10000000)")
  [ "$follows" = 1 ] && break
  sleep 0.1
done
echo "floor $follows"
$CLICKHOUSE_CLIENT -q "KILL QUERY WHERE query_id = '$query_id' SYNC" > /dev/null 2>&1
wait
