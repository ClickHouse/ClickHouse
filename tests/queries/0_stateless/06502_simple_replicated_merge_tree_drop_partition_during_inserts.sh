#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test reads the nodes of the table in Keeper by its path.

# A partition is dropped while two replicas insert into it. The transaction of `DROP PARTITION` replaces the parts of the partition
# with a marker of the removed range, which has the block number that the transaction allocates. A part that is inserted
# after the parts were listed has a lesser block number: the transaction checks that the partition did not change in the meantime
# and it is repeated otherwise, so no part stays in the common set of parts inside the removed range.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="/clickhouse/tables/${CLICKHOUSE_DATABASE}/t"

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (p UInt8, k UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY p ORDER BY k;
    CREATE TABLE r2 (p UInt8, k UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY p ORDER BY k;

    -- The parts stay as they are inserted, so the parts of the replicas are compared with the nodes in Keeper.
    SYSTEM STOP MERGES r1;
    SYSTEM STOP MERGES r2;
"

function insert_many()
{
    local table=$1 replica=$2
    for i in {1..40}; do
        $CLICKHOUSE_CLIENT -q "INSERT INTO $table VALUES (0, $((replica * 1000 + i)))"
    done
}

function drop_many()
{
    for _ in {1..8}; do
        $CLICKHOUSE_CLIENT -q "ALTER TABLE r1 DROP PARTITION 0"
    done
}

insert_many r1 1 &
insert_many r2 2 &
drop_many &
wait

$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;

    -- How many rows are left depends on the timing: the replicas have the same rows, and they are the rows of the parts in Keeper.
    SELECT 'the replicas have the same rows',
        (SELECT (count(), sum(k)) FROM r1) = (SELECT (count(), sum(k)) FROM r2);

    SELECT 'the replicas have the parts of the common set',
        (SELECT groupArraySorted(100)(name) FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND active)
            = (SELECT groupArraySorted(100)(name) FROM system.zookeeper WHERE path = '$TABLE_PATH/parts/0' AND splitByChar('_', name)[4] = '0'),
        (SELECT groupArraySorted(100)(name) FROM system.parts WHERE database = currentDatabase() AND table = 'r2' AND active)
            = (SELECT groupArraySorted(100)(name) FROM system.zookeeper WHERE path = '$TABLE_PATH/parts/0' AND splitByChar('_', name)[4] = '0');

    -- All of it is removed by the last query, and the table works after that.
    ALTER TABLE r2 DROP PARTITION 0 SETTINGS alter_sync = 2;
    SELECT 'r1', count() FROM r1;
    SELECT 'r2', count() FROM r2;
    SELECT 'parts in Keeper', count() FROM system.zookeeper WHERE path = '$TABLE_PATH/parts/0' AND splitByChar('_', name)[4] = '0';

    INSERT INTO r1 VALUES (0, 1);
    SYSTEM SYNC REPLICA r2;
    SELECT 'r2', count() FROM r2;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
