#!/usr/bin/env bash
# Tags: long, no-parallel
# The singleton `MEMORY RESERVATION` resource is created and dropped by these tests.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

workload=w_$CLICKHOUSE_TEST_UNIQUE_NAME

function cleanup()
{
  $CLICKHOUSE_CLIENT -nm -q "DROP WORKLOAD $workload" >& /dev/null || :
  $CLICKHOUSE_CLIENT -q "DROP RESOURCE IF EXISTS memory" >& /dev/null || :
}
trap cleanup EXIT

# The workload has no soft limit, so the scheduler never asks to spill and only the static threshold can make a query
# spill. Without spilling, the aggregation of these keys peaks at about 220 MiB, well above the threshold of 10 MiB.
settings=(
  --workload "$workload"
  --max_rows_to_read 0
  --max_threads 4
  --min_bytes_to_spill 0
  --max_bytes_before_external_group_by 10Mi
  --max_bytes_ratio_before_external_group_by 0
  --log_comment "$CLICKHOUSE_TEST_UNIQUE_NAME"
)
aggregation="SELECT count(), sum(c) FROM (SELECT number AS k, count() AS c FROM numbers_mt(20e6) GROUP BY k)"
join="SELECT count() FROM numbers(1e6) l INNER JOIN numbers(1e6) r USING (number)"
join_settings="join_algorithm = 'hash', max_bytes_before_external_join = 0, max_bytes_ratio_before_external_join = 0"

# In order:
# - without a MEMORY RESERVATION resource the static threshold applies;
# - with it the workload decides: the static threshold does not apply, even though it is set explicitly;
# - a query that is not part of any workload keeps the static threshold;
# - with `enable_workload_memory_spilling = 0` the static threshold applies;
# - without a static threshold a hash join is still spillable by the workload: it reports reclaimable memory;
# - with `enable_workload_memory_spilling = 0` a hash join that a static threshold makes spillable reports nothing.
$CLICKHOUSE_CLIENT -nm "${settings[@]}" -q "
DROP RESOURCE IF EXISTS memory; -- A killed test may leave it
CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '4Gi';
$aggregation SETTINGS enable_workload_memory_spilling = 1;
CREATE OR REPLACE RESOURCE memory (MEMORY RESERVATION);
$aggregation SETTINGS enable_workload_memory_spilling = 1;
$aggregation SETTINGS enable_workload_memory_spilling = 1, workload = 'no_such_$workload';
$aggregation SETTINGS enable_workload_memory_spilling = 0;
$join SETTINGS enable_workload_memory_spilling = 1, $join_settings;
$join SETTINGS enable_workload_memory_spilling = 0, join_algorithm = 'hash', max_bytes_before_external_join = '1Gi', max_bytes_ratio_before_external_join = 0;
"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
SELECT
    Settings['enable_workload_memory_spilling'],
    ProfileEvents['ExternalAggregationWritePart'] > 0,
    ProfileEvents['MemoryReservationReclaimableBytes'] > 0
FROM system.query_log
WHERE current_database = currentDatabase()
    AND event_date >= yesterday()
    AND log_comment = '$CLICKHOUSE_TEST_UNIQUE_NAME'
    AND type = 'QueryFinish'
    AND query LIKE 'SELECT count()%'
ORDER BY event_time_microseconds
"
