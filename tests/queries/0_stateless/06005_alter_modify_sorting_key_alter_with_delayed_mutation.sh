#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about the replicas of ReplicatedMergeTree
# no-replicated-database: the queries of a Replicated database are executed one by one, so an insert cannot run while ALTER waits

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# ALTER does not set a TTL for a column that a previous sorting key depends on while the table has data parts with that key:
# its mutation (MATERIALIZE TTL) would change a key column of these parts, and it would never finish.
# The mutation can wait before it is assigned (the throttling of mutations). A replica that has not applied the change
# of the sorting key yet writes parts with the previous sorting key, and it can insert one meanwhile. The mutation covers
# the parts with lower block numbers, so ALTER looks at the parts again when the mutation has got its block numbers.

CLIENT="$CLICKHOUSE_CLIENT --allow_experimental_modify_sorting_key 1 --insert_keeper_fault_injection_probability 0"

function wait_for()
{
    for _ in {1..600}; do
        [ "$($CLICKHOUSE_CLIENT -q "$1")" == "$2" ] && return
        sleep 0.1
    done
    echo "timed out waiting for: $1"
}

$CLIENT -q "DROP TABLE IF EXISTS t_modify_key_alter_delay_r1 SYNC"
$CLIENT -q "DROP TABLE IF EXISTS t_modify_key_alter_delay_r2 SYNC"

$CLIENT -q "
    CREATE TABLE t_modify_key_alter_delay_r1 (a UInt64, x UInt64, d UInt64, dt Date)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_alter_delay', 'r1') ORDER BY x
    SETTINGS merge_parts_with_previous_sorting_key = 0,
        number_of_mutations_to_delay = 1, min_delay_to_mutate_ms = 5000, max_delay_to_mutate_ms = 5000"

$CLIENT -q "
    CREATE TABLE t_modify_key_alter_delay_r2 (a UInt64, x UInt64, d UInt64, dt Date)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_alter_delay', 'r2') ORDER BY x
    SETTINGS merge_parts_with_previous_sorting_key = 0"

unfinished="SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_modify_key_alter_delay_r1' AND NOT is_done"

# The second replica does not apply the change of the sorting key.
$CLIENT -q "SYSTEM STOP REPLICATION QUEUES t_modify_key_alter_delay_r2"
$CLIENT -q "SYSTEM STOP MERGES t_modify_key_alter_delay_r1"
$CLIENT -q "SYSTEM STOP MERGES t_modify_key_alter_delay_r2"
$CLIENT -q "ALTER TABLE t_modify_key_alter_delay_r1 MODIFY ORDER BY a SETTINGS alter_sync = 1"
$CLIENT -q "INSERT INTO t_modify_key_alter_delay_r1 VALUES (10, 100, 0, '2100-01-01')"

# This mutation is not finished while the merges are stopped, so the mutation of the next ALTER is delayed.
$CLIENT -q "ALTER TABLE t_modify_key_alter_delay_r1 UPDATE d = d + 1 WHERE 1 SETTINGS mutations_sync = 0"
wait_for "$unfinished" 1

# The first replica has no parts with the previous sorting key, so ALTER passes its first checks, and its mutation waits.
query_id="${CLICKHOUSE_DATABASE}_alter_with_delayed_mutation"
$CLIENT --query_id "$query_id" -q "ALTER TABLE t_modify_key_alter_delay_r1 MODIFY COLUMN x UInt64 TTL dt + INTERVAL 1 DAY SETTINGS alter_sync = 0" > "${CLICKHOUSE_TMP}/${query_id}.out" 2>&1 &
alter_pid=$!
wait_for "SELECT count() FROM system.processes WHERE query_id = '$query_id' AND ProfileEvents['DelayedMutations'] > 0" 1

# A part with the previous sorting key.
$CLIENT -q "INSERT INTO t_modify_key_alter_delay_r2 VALUES (1, 20, 0, '2100-01-01'), (2, 10, 0, '2100-01-01')"

wait $alter_pid
alter_failed=$?
alter_result=$(cat "${CLICKHOUSE_TMP}/${query_id}.out")
rm -f "${CLICKHOUSE_TMP}/${query_id}.out"

# Usually the part is inserted while the mutation of ALTER waits, and ALTER is refused: the replica has to get the part,
# or it has got it and knows its sorting key. If the insert was too slow, the part has a greater block number than
# the mutation, which does not cover it then. In both cases no mutation is left that cannot be finished.
if [ $alter_failed -ne 0 ] && [[ "$alter_result" == *CANNOT_ASSIGN_ALTER* || "$alter_result" == *ALTER_OF_COLUMN_IS_FORBIDDEN* ]]; then
    echo "ALTER is refused, or its mutation does not cover the part with the previous sorting key"
elif [ $alter_failed -eq 0 ]; then
    echo "ALTER is refused, or its mutation does not cover the part with the previous sorting key"
else
    echo "unexpected: ALTER failed: $alter_failed ($alter_result)"
fi

$CLIENT -q "SYSTEM START REPLICATION QUEUES t_modify_key_alter_delay_r2"
$CLIENT -q "SYSTEM START MERGES t_modify_key_alter_delay_r1"
$CLIENT -q "SYSTEM START MERGES t_modify_key_alter_delay_r2"
$CLIENT -q "SYSTEM SYNC REPLICA t_modify_key_alter_delay_r1"
$CLIENT -q "SYSTEM SYNC REPLICA t_modify_key_alter_delay_r2"

# Every mutation that was assigned can be finished on both replicas.
wait_for "
    SELECT count() FROM system.mutations
    WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_alter\\_delay\\_r%' AND NOT is_done" 0

$CLIENT -q "
    SELECT table, countIf(NOT is_done) FROM system.mutations
    WHERE database = currentDatabase() AND table LIKE 't\\_modify\\_key\\_alter\\_delay\\_r%' GROUP BY table ORDER BY table"
$CLIENT -q "SELECT a, x, d FROM t_modify_key_alter_delay_r1 ORDER BY a"
$CLIENT -q "SELECT a, x, d FROM t_modify_key_alter_delay_r2 ORDER BY a"

$CLIENT -q "DROP TABLE t_modify_key_alter_delay_r1 SYNC"
$CLIENT -q "DROP TABLE t_modify_key_alter_delay_r2 SYNC"
