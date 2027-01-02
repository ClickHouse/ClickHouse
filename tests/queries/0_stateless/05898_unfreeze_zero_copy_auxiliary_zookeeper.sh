#!/usr/bin/env bash
# Tags: zookeeper, no-fasttest, no-replicated-database, no-shared-merge-tree, no-simple-replicated-merge-tree
# Tag no-simple-replicated-merge-tree: zero-copy replication is not supported
# Tag no-fasttest: needs the `s3_no_cache` storage policy
# Tag no-replicated-database: an explicit ReplicatedMergeTree path and replica name are not accepted inside a Replicated database
# Tag no-shared-merge-tree: SharedMergeTree supports neither auxiliary ZooKeepers nor zero-copy replication

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A frozen part of a zero-copy table on an auxiliary ZooKeeper keeps its zero-copy lock in that ZooKeeper.
# Once the table's own part is gone, UNFREEZE must remove that lock, otherwise the blobs are never deleted.

function check()
{
    local case=$1
    local unfreeze=$2
    local table="t_${case}"

    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS ${table} SYNC;
        CREATE TABLE ${table} (k UInt64, s String)
        ENGINE = ReplicatedMergeTree('zookeeper2:/clickhouse/tables/{database}/${table}', 'r1') ORDER BY k
        SETTINGS storage_policy = 's3_no_cache', allow_remote_fs_zero_copy_replication = 1, disable_freeze_partition_for_zero_copy_replication = 0,
            old_parts_lifetime = 1, cleanup_delay_period = 1, max_cleanup_delay_period = 1, cleanup_delay_period_random_add = 0,
            cleanup_thread_preferred_points_per_iteration = 0, min_bytes_for_full_part_storage = 0"

    $CLICKHOUSE_CLIENT -q "
        INSERT INTO ${table} SETTINGS async_insert = 0, insert_keeper_fault_injection_probability = 0
        SELECT number, toString(number) FROM numbers(100)"

    local parts
    parts=$($CLICKHOUSE_CLIENT -q "SELECT arrayStringConcat(groupArray(concat('''', name, '''')), ',') FROM system.parts WHERE database = currentDatabase() AND table = '${table}' AND active FORMAT TSVRaw")
    local sid
    sid=$($CLICKHOUSE_CLIENT -q "
        SELECT value FROM system.zookeeper
        WHERE zookeeperName = 'zookeeper2' AND path = '/clickhouse/tables/' || currentDatabase() || '/${table}' AND name = 'table_shared_id'")

    $CLICKHOUSE_CLIENT -q "ALTER TABLE ${table} FREEZE WITH NAME '${CLICKHOUSE_TEST_UNIQUE_NAME}_${case}'" > /dev/null
    $CLICKHOUSE_CLIENT -q "TRUNCATE TABLE ${table}"
    # `_state` makes system.parts also list parts in the `Deleting` state, which are not yet removed from the disk.
    local removed=0
    for _ in {1..120}; do
        if [[ $($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '${table}' AND _state != 'Active'") -eq 0 ]]; then
            removed=1
            break
        fi
        sleep 0.5
    done
    [[ $removed -eq 1 ]] || echo "Timed out waiting for the removal of the old parts of ${table}" >&2

    local locks="SELECT count() FROM system.zookeeper
        WHERE zookeeperName = 'zookeeper2' AND path = '/clickhouse/zero_copy/zero_copy_s3/${sid}' AND name IN (${parts})"

    echo -e "${case}\tlock kept by the snapshot\t$($CLICKHOUSE_CLIENT -q "$locks")"
    $CLICKHOUSE_CLIENT -q "$unfreeze" > /dev/null
    echo -e "${case}\tlock after unfreeze\t$($CLICKHOUSE_CLIENT -q "$locks")"

    $CLICKHOUSE_CLIENT -q "DROP TABLE ${table} SYNC"
}

check alter "ALTER TABLE t_alter UNFREEZE WITH NAME '${CLICKHOUSE_TEST_UNIQUE_NAME}_alter'"
check system "SYSTEM UNFREEZE WITH NAME '${CLICKHOUSE_TEST_UNIQUE_NAME}_system'"
