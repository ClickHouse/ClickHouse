#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test relies on the number of replicas of the table and reads the nodes of the table in Keeper by its path.

# A replica tells that it has a part by creating a node of its own, `part_replicas/{partition_id}/{part_name}/{replica}`.
# The node of the part in the common set of parts is not rewritten for it, so the replicas that obtain the same part
# do not conflict with each other, and what is written to Keeper for a part does not grow with the square of the number of replicas.
# The nodes of the registrations of the parts that are removed from the common set are removed in background.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
REPLICAS="1 2 3 4 5"

# The caller prints the state after that, so a timeout shows up as a difference with the reference.
function wait_for_result()
{
    local query=$1
    local expected=$2
    local deadline=$((SECONDS + 120))
    while (( SECONDS < deadline )); do
        [ "$($CLICKHOUSE_CLIENT -q "$query")" == "$expected" ] && return
        sleep 0.2
    done
}

# The replicas do not assign merges in background, so the only merge is the one of the `OPTIMIZE` query below.
# The first replica merges the parts, and the other replicas fetch the result.
for i in $REPLICAS; do
    $CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
        DROP TABLE IF EXISTS r$i SYNC;
        CREATE TABLE r$i (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r$i') ORDER BY key
            SETTINGS cleanup_delay_period = 1, cleanup_delay_period_random_add = 0, max_replicated_merges_in_queue = 0,
                always_fetch_merged_part = $((i == 1 ? 0 : 1));
    "
done

# Every replica inserts a part, and every other replica fetches it.
for i in $REPLICAS; do
    $CLICKHOUSE_CLIENT -q "INSERT INTO r$i VALUES ($i)"
done

for i in $REPLICAS; do
    $CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA r$i; SELECT 'r$i', count(), sum(key) FROM r$i"
done

$CLICKHOUSE_CLIENT -q "
    SELECT 'parts of the common set', groupArray(name) FROM (SELECT name FROM system.zookeeper WHERE path = '$TABLE_PATH/parts/all' ORDER BY name);

    -- Every replica is registered for every part.
    SELECT 'registrations', part, groupArray(name)
    FROM (SELECT substring(path, length('$TABLE_PATH') + 2) AS part, name FROM system.zookeeper WHERE path IN (
        '$TABLE_PATH/part_replicas/all/all_0_0_0', '$TABLE_PATH/part_replicas/all/all_1_1_0', '$TABLE_PATH/part_replicas/all/all_2_2_0',
        '$TABLE_PATH/part_replicas/all/all_3_3_0', '$TABLE_PATH/part_replicas/all/all_4_4_0') ORDER BY part, name)
    GROUP BY part ORDER BY part;

    -- The node of a part was written once, by the INSERT: the four replicas that have fetched the part have not changed it.
    SELECT 'versions of the nodes of the parts', groupUniqArray(version) FROM system.zookeeper WHERE path = '$TABLE_PATH/parts/all';
"

$CLICKHOUSE_CLIENT -q "OPTIMIZE TABLE r1 FINAL"

for i in $REPLICAS; do
    $CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA r$i; SELECT 'r$i after the merge', count(), sum(key), (SELECT groupArray(name) FROM system.parts WHERE database = currentDatabase() AND table = 'r$i' AND active) FROM r$i"
done

# The nodes of the registrations of the source parts are not removed by the transaction of the merge: the cleanup does it.
wait_for_result "SELECT count() FROM system.zookeeper WHERE path = '$TABLE_PATH/part_replicas/all'" 1

$CLICKHOUSE_CLIENT -q "
    SELECT 'parts of the common set', groupArray(name) FROM (SELECT name FROM system.zookeeper WHERE path = '$TABLE_PATH/parts/all' ORDER BY name);
    SELECT 'nodes of registrations', groupArray(name) FROM (SELECT name FROM system.zookeeper WHERE path = '$TABLE_PATH/part_replicas/all' ORDER BY name);
    SELECT 'registrations', groupArray(name) FROM (SELECT name FROM system.zookeeper WHERE path = '$TABLE_PATH/part_replicas/all/all_0_4_1' ORDER BY name);

    -- The node of the merged part was written twice: when the merge was assigned and when the first replica has produced the part.
    SELECT 'version of the node of the part', version FROM system.zookeeper WHERE path = '$TABLE_PATH/parts/all';
"

# The partition is removed: the part is replaced with a marker of the removed range, and when all replicas have processed it,
# the marker is removed with the nodes of its registrations as well.
$CLICKHOUSE_CLIENT -q "ALTER TABLE r1 DROP PARTITION ID 'all'"

wait_for_result "SELECT (SELECT count() FROM system.zookeeper WHERE path = '$TABLE_PATH/parts/all'), (SELECT count() FROM system.zookeeper WHERE path = '$TABLE_PATH/part_replicas/all')" "0	0"

$CLICKHOUSE_CLIENT -q "
    SELECT 'parts of the common set', count() FROM system.zookeeper WHERE path = '$TABLE_PATH/parts/all';
    SELECT 'nodes of registrations', count() FROM system.zookeeper WHERE path = '$TABLE_PATH/part_replicas/all';
"

for i in $REPLICAS; do
    $CLICKHOUSE_CLIENT -q "SELECT 'r$i after the removal', count() FROM r$i; DROP TABLE r$i SYNC"
done
