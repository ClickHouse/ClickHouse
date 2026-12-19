#!/usr/bin/env bash
# Tags: no-replicated-database, no-fasttest
# no-replicated-database - path in zookeeper differs with replicated database

# An update with the new name of a column, started during `RENAME COLUMN`, must wait for a running
# update with the old name in 'auto' mode.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

set -e

# The first update is slow while it reads. Then `x` is renamed to `x2` and the second update runs with the new name.
# Both updates must apply: (1 + 10) * 2 = 22.
function run_case()
{
    local table=$1
    local engine=$2

    $CLICKHOUSE_CLIENT --query "
        DROP TABLE IF EXISTS $table SYNC;

        CREATE TABLE $table (id UInt64, x UInt64)
        ENGINE = $engine ORDER BY id
        SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

        INSERT INTO $table VALUES (5, 1);
    "

    local query_id="${CLICKHOUSE_DATABASE}_${table}_first"
    $CLICKHOUSE_CLIENT --query_id "$query_id" --query "UPDATE $table SET x = x + 10 + sleepEachRow(3) * 0 WHERE id = 5 SETTINGS update_parallel_mode = 'auto', enable_shared_storage_snapshot_in_query = 0" &
    for _ in {1..600}; do
        [[ $($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.processes WHERE query_id = '$query_id' AND elapsed > 0.5") == 1 ]] && break
        sleep 0.1
    done

    $CLICKHOUSE_CLIENT --query "ALTER TABLE $table RENAME COLUMN x TO x2" &

    for _ in {1..600}; do
        [[ $($CLICKHOUSE_CLIENT --query "SELECT count() FROM system.columns WHERE database = currentDatabase() AND table = '$table' AND name = 'x2'") == 1 ]] && break
        sleep 0.1
    done

    $CLICKHOUSE_CLIENT --query "UPDATE $table SET x2 = x2 * 2 WHERE id = 5 SETTINGS update_parallel_mode = 'auto'"

    wait

    $CLICKHOUSE_CLIENT --query "SELECT id, x2 FROM $table ORDER BY id SETTINGS apply_patch_parts = 1"
    $CLICKHOUSE_CLIENT --query "DROP TABLE $table SYNC"
}

run_case t_lwu_rename_rmt "ReplicatedMergeTree('/zookeeper/{database}/t_lwu_rename_rmt/', '1')"
run_case t_lwu_rename_mt "MergeTree"
