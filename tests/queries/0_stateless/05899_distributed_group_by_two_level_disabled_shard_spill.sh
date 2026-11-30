#!/usr/bin/env bash
# Tags: no-parallel, no-parallel-replicas, no-fasttest
# Random settings limits: index_granularity=(None, 8192)
# The singleton memory reservation resource is shared with the other workload tests.
# The oracles observe the shards' own aggregation, which parallel replicas would move to replica queries.
# The paced reads take longer than the fast test allows a no-parallel test.
# With larger granules each part of tp is read as one block, so the spill request may come too late.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

user=u_$CLICKHOUSE_TEST_UNIQUE_NAME
workload=w_$CLICKHOUSE_TEST_UNIQUE_NAME
resource=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.resources WHERE unit = 'MemoryByte'")
created_resource=
function cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP WORKLOAD IF EXISTS $workload" >/dev/null 2>&1 || :
    $CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $user" >/dev/null 2>&1 || :
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS t" >/dev/null 2>&1 || :
    $CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS tp" >/dev/null 2>&1 || :
    if [[ -n $created_resource ]]; then
        $CLICKHOUSE_CLIENT -q "DROP RESOURCE $resource" >/dev/null 2>&1 || :
    fi
}
trap cleanup EXIT

if [[ -z $resource ]]; then
    resource=memory_$CLICKHOUSE_TEST_UNIQUE_NAME
    $CLICKHOUSE_CLIENT -q "CREATE RESOURCE $resource (MEMORY RESERVATION)"
    created_resource=1
fi

# The constraint of the user changes an aggregation method setting of the initiator, so a secondary query of this user
# disables two-level aggregation and must send single-level blocks.
# t is read in its four stored blocks: a spill request is served between blocks, and few blocks keep the spills few.
$CLICKHOUSE_CLIENT -nm -q "
CREATE USER $user IDENTIFIED WITH no_password SETTINGS enable_fixed_and_packed_string_keys_in_aggregation = 0 CONST;
CREATE TABLE t (k UInt32, s String) ENGINE = Memory;
INSERT INTO t SELECT number % 20000, if(number % 5 = 0, '', concat('s', toString(number % 7))) FROM numbers(100000)
    SETTINGS max_block_size = 25000, max_insert_threads = 1;
CREATE TABLE tp (k UInt32, s String) ENGINE = MergeTree ORDER BY tuple();
SYSTEM STOP MERGES tp;
INSERT INTO tp SELECT * FROM t;
ALTER TABLE tp ADD PROJECTION p (SELECT k, s, count() GROUP BY k, s);
INSERT INTO tp SELECT k, s FROM t, numbers(3) AS n SETTINGS max_insert_threads = 1, min_insert_block_size_rows = 400000, min_insert_block_size_bytes = 0;
GRANT SELECT ON $CLICKHOUSE_DATABASE.t TO $user;
GRANT SELECT ON $CLICKHOUSE_DATABASE.tp TO $user;
CREATE WORKLOAD $workload SETTINGS max_memory = '1Gi', max_memory_before_spill = '4Mi';
"

# The only spill trigger is the workload soft limit.
spill_settings="max_bytes_before_external_group_by = 0, max_bytes_ratio_before_external_group_by = 0,
    enable_adaptive_aggregator = 0, enable_adaptive_memory_spill_scheduler = 0,
    collect_hash_table_stats_during_aggregation = 0, min_bytes_to_spill = 1048576"
# The memory scheduler requests a spill asynchronously: a pause between the blocks lets the request arrive before
# an aggregation consumes its last block.
pace="NOT sleepEachRow(0.00001)"

# 127.0.0.1 is the local shard: it runs inside the initial query, with the packed method and two-level aggregation.
# 127.0.0.2 is a secondary query of the constrained user, under the same workload.
for m in 0 1; do
    $CLICKHOUSE_CLIENT --workload "$workload" --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_dist$m" -q "
        SELECT count(), sum(c), min(c), max(c) FROM (SELECT k, s, count() AS c
            FROM remote('127.0.0.{1,2}', $CLICKHOUSE_DATABASE, t, '$user', '') WHERE $pace GROUP BY k, s)
        SETTINGS prefer_localhost_replica = 1, distributed_aggregation_memory_efficient = $m, serialize_query_plan = 0,
            enable_fixed_and_packed_string_keys_in_aggregation = 1, group_by_two_level_threshold = 1,
            group_by_two_level_threshold_bytes = 1, $spill_settings, max_threads = 2, max_block_size = 2000"
done

# The aggregate projection step: the first part of tp has no projection, the others have it.
$CLICKHOUSE_CLIENT --workload "$workload" --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_proj" -q "
    SELECT count(), sum(c), min(c), max(c) FROM (SELECT k, s, count() AS c
        FROM remote('127.0.0.{1,2}', $CLICKHOUSE_DATABASE, tp, '$user', '') WHERE $pace GROUP BY k, s)
    SETTINGS prefer_localhost_replica = 1, distributed_aggregation_memory_efficient = 0, serialize_query_plan = 0,
        optimize_use_projections = 1, force_optimize_projection = 1,
        enable_fixed_and_packed_string_keys_in_aggregation = 1, group_by_two_level_threshold = 1,
        group_by_two_level_threshold_bytes = 1, $spill_settings, max_threads = 2, max_block_size = 65536"

# A single-stream partial aggregation, whose two-level thresholds only the single-stream optimization zeroes, keeps
# spilling: both shards are local, and the first one aggregates all of t in one stream.
$CLICKHOUSE_CLIENT --workload "$workload" --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_single" -q "
    SELECT count(), sum(c), min(c), max(c) FROM (SELECT k, s, count() AS c
        FROM remote('127.0.0.{1,1}', $CLICKHOUSE_DATABASE, t) WHERE shardNum() = 1 AND $pace GROUP BY k, s)
    SETTINGS prefer_localhost_replica = 1, serialize_query_plan = 0, $spill_settings, max_threads = 1, max_block_size = 2000"

# So does a final aggregation whose settings disable two-level aggregation: it is merged on this server.
$CLICKHOUSE_CLIENT --workload "$workload" --log_comment "${CLICKHOUSE_TEST_UNIQUE_NAME}_final_zero" -q "
    SELECT count(), sum(c) FROM (SELECT number % 100000 AS k, count() AS c FROM numbers(200000) WHERE $pace GROUP BY k)
    SETTINGS max_threads = 2, group_by_two_level_threshold = 0, group_by_two_level_threshold_bytes = 0, $spill_settings, max_block_size = 65536"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"

# Every query spilled.
$CLICKHOUSE_CLIENT -q "
SELECT substring(log_comment, length('$CLICKHOUSE_TEST_UNIQUE_NAME') + 2) AS run, ProfileEvents['ExternalAggregationWritePart'] > 0
FROM system.query_log
WHERE event_date >= yesterday() AND log_comment LIKE '${CLICKHOUSE_TEST_UNIQUE_NAME}\_%' AND is_initial_query
    AND current_database = currentDatabase() AND type = 'QueryFinish'
ORDER BY run"

# The remote shard ran as the constrained user, with two-level aggregation disabled, and neither wrote a part nor reported reclaimable memory.
$CLICKHOUSE_CLIENT -q "
SELECT substring(log_comment, length('$CLICKHOUSE_TEST_UNIQUE_NAME') + 2) AS run, user = '$user', Settings['group_by_two_level_threshold'],
    ProfileEvents['ExternalAggregationWritePart'], ProfileEvents['MemoryReservationReclaimableBytes']
FROM system.query_log
WHERE event_date >= yesterday() AND log_comment LIKE '${CLICKHOUSE_TEST_UNIQUE_NAME}\_%' AND NOT is_initial_query
    AND type = 'QueryFinish'
ORDER BY run"

$CLICKHOUSE_CLIENT -q "
SELECT count() > 0 FROM (EXPLAIN SELECT k, s, count() FROM tp GROUP BY k, s SETTINGS optimize_use_projections = 1)
WHERE explain ILIKE '%AggregatingProjection%'"
