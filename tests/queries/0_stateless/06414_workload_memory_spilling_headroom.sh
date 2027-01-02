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

# A single-level aggregation spills by converting its table to two-level first, which copies the table: about
# 256 MiB here, against a gap of 20 MiB between the soft and the hard limit. The table reports that as the headroom
# of its spill, so the spill is asked for early enough to fit under `max_memory`. At the soft limit the spill would
# take the query to about 770 MiB.
settings=(
  --workload "$workload"
  --max_rows_to_read 0
  --max_threads 1
  --group_by_two_level_threshold 0
  --group_by_two_level_threshold_bytes 0
  --enable_adaptive_aggregator 0
  --collect_hash_table_stats_during_aggregation 0
  --max_bytes_before_external_group_by 0
  --max_bytes_ratio_before_external_group_by 0
  --max_untracked_memory 1Mi
  --min_bytes_to_spill 8Mi
  --log_comment "$CLICKHOUSE_TEST_UNIQUE_NAME"
)
$CLICKHOUSE_CLIENT -nm "${settings[@]}" -q "
CREATE OR REPLACE RESOURCE memory (MEMORY RESERVATION);
CREATE OR REPLACE WORKLOAD $workload SETTINGS max_memory = '520Mi', max_memory_before_spill = '500Mi';
SELECT count(), sum(c) FROM (SELECT number AS k, count() AS c FROM numbers(20e6) GROUP BY k);
"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT -q "
SELECT
    ProfileEvents['MemoryReservationSpilledBytes'] > 0 AS spilled,
    memory_usage < 600 * 1024 * 1024 AS peak_fits,
    ProfileEvents['MemoryReservationSpillHeadroomBytes'] >= ProfileEvents['MemoryReservationSpillPeakGrowthBytes'] AS headroom_covers_spill
FROM system.query_log
WHERE current_database = currentDatabase()
    AND event_date >= yesterday()
    AND log_comment = '$CLICKHOUSE_TEST_UNIQUE_NAME'
    AND type = 'QueryFinish'
    AND query LIKE 'SELECT count(), sum(c)%'
"
