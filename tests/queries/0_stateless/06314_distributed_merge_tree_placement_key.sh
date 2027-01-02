#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test creates five replicas of a table in one server and reads the nodes of the table by its path.

# What decides which replicas store a part: `distributed_placement_key` and `distributed_placement_groups`.
# The parts are written by a replica that does not store parts, so every part is where the placement puts it.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

function run_case()
{
    local name=$1
    local settings=$2
    local table_path="/clickhouse/tables/$CLICKHOUSE_DATABASE/$name"

    for i in 1 2 3 4 5; do
        local store_parts=1
        [ "$i" = "1" ] && store_parts=0

        $CLICKHOUSE_CLIENT --enable_distributed_merge_tree 1 -q "
            DROP TABLE IF EXISTS ${name}_r$i SYNC;
            CREATE TABLE ${name}_r$i (k UInt64, p UInt8) ENGINE = DistributedMergeTree('/clickhouse/tables/{database}/$name', 'r$i')
                PARTITION BY p ORDER BY k
                SETTINGS distributed_replicas_per_part = 2, max_replicated_merges_in_queue = 0, distributed_store_parts = $store_parts, $settings;
        "
    done

    for i in 1 2 3 4; do
        $CLICKHOUSE_CLIENT -q "INSERT INTO ${name}_r1 SELECT $i * 1000 + number, number % 4 FROM numbers(1000)"
    done

    for i in 1 2 3 4 5; do
        $CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA ${name}_r$i"
    done

    # The replica that has written the parts removes them when the other replicas have them.
    for _ in $(seq 1 300); do
        active_parts=$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = '${name}_r1' AND active")
        [ "$active_parts" = "0" ] && break
        sleep 0.2
    done

    $CLICKHOUSE_CLIENT -q "
        SELECT '$name: the parts, the number of different sets of replicas, the greatest number of different sets of replicas in a partition';
        SELECT count(), uniqExact(replicas), max(sets_in_partition) FROM
        (
            SELECT replicas, uniqExact(replicas) OVER (PARTITION BY partition_id) AS sets_in_partition FROM
            (
                SELECT path, splitByChar('/', path)[-2] AS partition_id, arraySort(groupArray(name)) AS replicas
                FROM system.zookeeper
                WHERE path IN
                (
                    SELECT path || '/' || name FROM system.zookeeper
                    WHERE path IN (SELECT '$table_path/parts/' || name FROM system.zookeeper WHERE path = '$table_path/parts')
                )
                GROUP BY path
            )
        );

        SELECT '$name: the rows', count(), sum(k) FROM ${name}_r1;
        SELECT '$name: the rows', count(), sum(k) FROM ${name}_r3;
    "

    for i in 1 2 3 4 5; do
        $CLICKHOUSE_CLIENT -q "DROP TABLE ${name}_r$i SYNC"
    done
}

# All parts of a partition are on the same replicas.
run_case by_partition "distributed_placement_key = 'partition'"

# All parts of the table are on the same replicas.
run_case by_table "distributed_placement_key = 'table'"

# The parts are divided into two groups, so they are on at most two different sets of replicas.
run_case two_groups "distributed_placement_key = 'part', distributed_placement_groups = 2"
