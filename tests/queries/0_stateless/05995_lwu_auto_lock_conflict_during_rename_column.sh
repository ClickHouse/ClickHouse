#!/usr/bin/env bash
# Tags: no-replicated-database, no-parallel, no-fasttest
# no-replicated-database - path in zookeeper differs with replicated database
# no-parallel: the failpoint fires once globally, a concurrent test could take the pause.

# An update with the new name of a column, started during `RENAME COLUMN`, must wait for a running
# update with the old name in 'auto' mode.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# shellcheck source=./parts.lib
. "$CURDIR"/parts.lib

set -e

failpoint_name="rmt_lightweight_update_sleep_after_block_allocation"
storage_policy=`$CLICKHOUSE_CLIENT -q "SELECT value FROM system.merge_tree_settings WHERE name = 'storage_policy'"`

if [[ "$storage_policy" == "s3_with_keeper" ]]; then
    failpoint_name="smt_lightweight_update_sleep_after_block_allocation"
fi

function cleanup()
{
    $CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT $failpoint_name" 2>/dev/null || true
    wait || true
    $CLICKHOUSE_CLIENT --query "DROP TABLE IF EXISTS t_lwu_rename_1 SYNC; DROP TABLE IF EXISTS t_lwu_rename_2 SYNC" 2>/dev/null || true
}
trap cleanup EXIT

function create_table()
{
    $CLICKHOUSE_CLIENT --query "
        DROP TABLE IF EXISTS $1 SYNC;

        CREATE TABLE $1 (id UInt64, x UInt64)
        ENGINE = ReplicatedMergeTree('/zookeeper/{database}/$1/', '1') ORDER BY id
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

        INSERT INTO $1 VALUES (5, 1);
    "
}

# Renames `x` to `x2` and runs the second update with the new name. Both updates must apply: (1 + 10) * 2 = 22.
function rename_and_update()
{
    $CLICKHOUSE_CLIENT --query "ALTER TABLE $1 RENAME COLUMN x TO x2" &

    for _ in {1..600}; do
        [[ $($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = '$1' AND name = 'x2'") == 1 ]] && break
        sleep 0.1
    done

    $CLICKHOUSE_CLIENT --query "UPDATE $1 SET x2 = x2 * 2 WHERE id = 5 SETTINGS update_parallel_mode = 'auto'"

    wait

    $CLICKHOUSE_CLIENT --query "SELECT id, x2 FROM $1 ORDER BY id SETTINGS apply_patch_parts = 1"
}

# 1. The first update pauses before it reads. It keeps its metadata, otherwise it fails on the renamed column.
create_table t_lwu_rename_1
$CLICKHOUSE_CLIENT --query "SYSTEM ENABLE FAILPOINT $failpoint_name"
$CLICKHOUSE_CLIENT --query "UPDATE t_lwu_rename_1 SET x = x + 10 WHERE id = 5 SETTINGS update_parallel_mode = 'auto', enable_shared_storage_snapshot_in_query = 1" &
wait_for_block_allocated "/zookeeper/$CLICKHOUSE_DATABASE/t_lwu_rename_1/block_numbers/all" "block-0000000001"
rename_and_update t_lwu_rename_1

# 2. The first update is slow while it reads, after it has taken its metadata.
create_table t_lwu_rename_2
query_id_1="${CLICKHOUSE_DATABASE}_lwu_rename_2_first"
$CLICKHOUSE_CLIENT --query_id "$query_id_1" --query "UPDATE t_lwu_rename_2 SET x = x + 10 + sleepEachRow(3) * 0 WHERE id = 5 SETTINGS update_parallel_mode = 'auto', enable_shared_storage_snapshot_in_query = 0" &
for _ in {1..600}; do
    [[ $($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '$query_id_1' AND elapsed > 0.5") == 1 ]] && break
    sleep 0.1
done
rename_and_update t_lwu_rename_2
