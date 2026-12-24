#!/usr/bin/env bash
# Tags: zookeeper, no-parallel, no-fasttest, no-shared-merge-tree, no-replicated-database
# no-parallel: `replicated_queue_fail_next_entry` is a server-global ONCE failpoint, so a concurrent copy
#              of the test would consume it instead of the ALTER_METADATA entry of this test
# no-fasttest: the tests with failpoints run alone, and such tests are kept out of the fast test
# no-shared-merge-tree: the test is about the replication queue of ReplicatedMergeTree
# no-replicated-database: the test holds the ALTER_METADATA entry of one of the replicas

# A replica that has not applied `ALTER TABLE ... MODIFY ORDER BY` yet can already have a data part with the new
# sorting key: it fetches the part from a replica that has applied the ALTER. Such a replica can assign a merge
# of this part, but nobody executes the merge with the metadata of that replica: a merge of a replicated table
# is always done from an entry of the replication log, and a replica does not execute the entry
# while a source part has a newer version of metadata than the table (see `MergeFromLogEntryTask::prepare`).
# So the merged part is written only with the new sorting key.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

function restore_failpoints()
{
    # Unconditionally: nothing guarantees that the ONCE failpoint was consumed, and a failpoint
    # that is left enabled fires in whatever test runs next.
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT replicated_queue_fail_next_entry" ||:

    if [ -z "${held_replica:-}" ]; then
        return
    fi

    # Let the failed ALTER_METADATA entry be executed.
    $CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT replicated_queue_unfail_entries" ||:
    $CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA $held_replica" ||:
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT replicated_queue_unfail_entries" ||:
}
trap restore_failpoints EXIT

# No merges are assigned in the background: the test assigns the only merge by itself.
$CLICKHOUSE_CLIENT -m --insert_keeper_fault_injection_probability=0 -q "
    DROP TABLE IF EXISTS t_modify_key_lag_r1;
    DROP TABLE IF EXISTS t_modify_key_lag_r2;

    CREATE TABLE t_modify_key_lag_r1 (a UInt64, b UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_lag', 'r1') ORDER BY a
    SETTINGS max_bytes_to_merge_at_max_space_in_pool = 0, index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;

    CREATE TABLE t_modify_key_lag_r2 (a UInt64, b UInt64)
    ENGINE = ReplicatedMergeTree('/clickhouse/tables/{database}/t_modify_key_lag', 'r2') ORDER BY a
    SETTINGS max_bytes_to_merge_at_max_space_in_pool = 0, index_granularity = 10, index_granularity_bytes = 0, min_bytes_for_wide_part = 0;

    INSERT INTO t_modify_key_lag_r1 SELECT number, 1000 - number FROM numbers(100);

    -- No entry is left in the queues that could consume the failpoint instead of ALTER_METADATA.
    SYSTEM SYNC REPLICA t_modify_key_lag_r1;
    SYSTEM SYNC REPLICA t_modify_key_lag_r2;
"

# The ALTER_METADATA entry fails on one of the replicas: this replica keeps the entry in its queue and keeps the sorting key,
# and the other one applies the ALTER.
$CLICKHOUSE_CLIENT -m --allow_experimental_modify_sorting_key 1 --force_primary_key_reverse_order 0 -q "
    SYSTEM ENABLE FAILPOINT replicated_queue_fail_next_entry;
    ALTER TABLE t_modify_key_lag_r1 MODIFY ORDER BY b SETTINGS alter_sync = 0;

    SYSTEM SYNC REPLICA t_modify_key_lag_r1 PULL;
    SYSTEM SYNC REPLICA t_modify_key_lag_r2 PULL;
"

# Which of the replicas has consumed the failpoint is not fixed.
held_replica=
advanced_replica=
for ((i = 0; i < 300; ++i)); do
    key1=$($CLICKHOUSE_CLIENT -q "SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_lag_r1'")
    key2=$($CLICKHOUSE_CLIENT -q "SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = 't_modify_key_lag_r2'")
    if [[ $key1 == "b" && $key2 == "a" ]]; then
        held_replica=t_modify_key_lag_r2 && advanced_replica=t_modify_key_lag_r1 && break
    fi
    if [[ $key2 == "b" && $key1 == "a" ]]; then
        held_replica=t_modify_key_lag_r1 && advanced_replica=t_modify_key_lag_r2 && break
    fi
    sleep 0.1
done
if [[ -z $held_replica ]]; then
    echo "The sorting keys of the replicas did not diverge" >&2 && exit 1
fi

# A part with the new sorting key, which the replica that lags behind fetches.
# The other replica will not be able to do the merge, so only the replica that lags behind can.
$CLICKHOUSE_CLIENT -m --insert_keeper_fault_injection_probability=0 -q "
    SYSTEM STOP MERGES $advanced_replica;
    INSERT INTO $advanced_replica SELECT number + 100, 100 - number FROM numbers(100);
    SYSTEM SYNC REPLICA $advanced_replica PULL;
"

for ((i = 0; i < 300; ++i)); do
    fetched=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '$held_replica' AND active AND sorting_key_version = 1")
    if [[ $fetched -eq 1 ]]; then
        break
    fi
    sleep 0.1
done

echo -n 'the replica that lags behind has the previous sorting key: '
$CLICKHOUSE_CLIENT -q "SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = '$held_replica'"
echo -n 'ALTER_METADATA is still in its queue: '
$CLICKHOUSE_CLIENT -q "SELECT count() FROM system.replication_queue WHERE database = currentDatabase() AND table = '$held_replica' AND type = 'ALTER_METADATA' AND num_tries > 0"
echo 'its parts (level, rows, the version of the sorting key):'
$CLICKHOUSE_CLIENT -q "SELECT level, rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = '$held_replica' AND active ORDER BY name"

# The replica that lags behind assigns a merge of the part that has the previous sorting key with the part that has the new one.
$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE $held_replica FINAL SETTINGS alter_sync = 0"

for ((i = 0; i < 300; ++i)); do
    tried=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.replication_queue WHERE database = currentDatabase() AND table = '$held_replica' AND type = 'MERGE_PARTS' AND num_tries + num_postponed > 0")
    if [[ $tried -eq 1 ]]; then
        break
    fi
    sleep 0.1
done

echo -n 'the merge is assigned and it is not done while the replica lags behind: '
$CLICKHOUSE_CLIENT -q "
    SELECT
        (SELECT count() FROM system.replication_queue WHERE database = currentDatabase() AND table = '$held_replica' AND type = 'MERGE_PARTS' AND num_tries + num_postponed > 0),
        (SELECT count() FROM system.parts WHERE database = currentDatabase() AND table IN ('t_modify_key_lag_r1', 't_modify_key_lag_r2') AND level > 0)"

# The replica applies the ALTER, and then it does the merge.
restore_failpoints
trap '' EXIT

$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA $held_replica"

echo 'the merged part on the replica that lagged behind (level, rows, the version of the sorting key):'
$CLICKHOUSE_CLIENT -q "
    SELECT level, rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = '$held_replica' AND active ORDER BY name;
    SELECT sorting_key FROM system.tables WHERE database = currentDatabase() AND name = '$held_replica';
    SELECT count(), sum(a), sum(b), groupArray(b) = arraySort(groupArray(b)) FROM (SELECT a, b FROM $held_replica ORDER BY _part, _part_offset);
"

held_replica=

$CLICKHOUSE_CLIENT -m -q "
    SYSTEM START MERGES $advanced_replica;
    SYSTEM SYNC REPLICA $advanced_replica;
"

echo 'the merged part on the other replica (level, rows, the version of the sorting key):'
$CLICKHOUSE_CLIENT -q "
    SELECT level, rows, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = '$advanced_replica' AND active ORDER BY name;
    SELECT count(), sum(a), sum(b), groupArray(b) = arraySort(groupArray(b)) FROM (SELECT a, b FROM $advanced_replica ORDER BY _part, _part_offset);
"

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE t_modify_key_lag_r1;
    DROP TABLE t_modify_key_lag_r2;
"
