#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test reads the nodes of the table in Keeper by its path.

# Three replicas insert at the same time. A block number is allocated by the `Increment` request of Keeper in the transaction
# that adds the part, and Keeper puts the number into the name of the part. So the transactions of the replicas do not depend
# on each other, every part gets its own block number, and there are no block numbers without a part.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="/clickhouse/tables/${CLICKHOUSE_DATABASE}/t"

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;
    DROP TABLE IF EXISTS r3 SYNC;

    CREATE TABLE r1 (p UInt8, k UInt64, v UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY p ORDER BY k;
    CREATE TABLE r2 (p UInt8, k UInt64, v UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY p ORDER BY k;
    CREATE TABLE r3 (p UInt8, k UInt64, v UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r3') PARTITION BY p ORDER BY k;

    -- The parts stay as they are inserted.
    SYSTEM STOP MERGES r1;
    SYSTEM STOP MERGES r2;
    SYSTEM STOP MERGES r3;
"

# Every INSERT has rows for two partitions: two parts with two block numbers, in one transaction.
function insert_many()
{
    local table=$1 replica=$2
    for i in {1..15}; do
        $CLICKHOUSE_CLIENT -q "INSERT INTO $table VALUES (0, $((replica * 1000 + i)), 0), (1, $((replica * 1000 + i)), 0)"
    done
}

insert_many r1 1 &
insert_many r2 2 &
insert_many r3 3 &
wait

$CLICKHOUSE_CLIENT -q "
    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;
    SYSTEM SYNC REPLICA r3;

    SELECT 'r1', count(), uniqExact(p, k) FROM r1;
    SELECT 'r2', count(), uniqExact(p, k) FROM r2;
    SELECT 'r3', count(), uniqExact(p, k) FROM r3;

    -- The parts of an INSERT have adjacent block numbers.
    SELECT 'parts of the replicas', count(), uniqExact(name), countIf(p0 + 1 != p1)
    FROM
    (
        SELECT k, minIf(_part, p = 0) AS name, toInt64(splitByChar('_', minIf(_part, p = 0))[2]) AS p0, toInt64(splitByChar('_', minIf(_part, p = 1))[2]) AS p1
        FROM r1 GROUP BY k
    );

    SELECT 'parts in Keeper', count(), uniqExact(block_number), min(block_number), max(block_number)
    FROM
    (
        SELECT toInt64(splitByChar('_', name)[2]) AS block_number FROM system.zookeeper
        WHERE path IN ('$TABLE_PATH/parts/0', '$TABLE_PATH/parts/1')
    );

    SELECT 'block_number', value FROM system.zookeeper WHERE path = '$TABLE_PATH' AND name = 'block_number';

    -- A removed range and a mutation get the next block numbers. The name of the node of a mutation is its version.
    ALTER TABLE r3 DROP PARTITION 1 SETTINGS alter_sync = 2;
    SELECT 'block_number', value FROM system.zookeeper WHERE path = '$TABLE_PATH' AND name = 'block_number';

    SYSTEM START MERGES r1;
    SYSTEM START MERGES r2;
    SYSTEM START MERGES r3;
    ALTER TABLE r2 UPDATE v = 1 WHERE p = 0 SETTINGS mutations_sync = 2;
    SELECT 'mutation', mutation_id FROM system.mutations WHERE database = currentDatabase() AND table = 'r1';
    SELECT 'mutation in Keeper', name FROM system.zookeeper WHERE path = '$TABLE_PATH/mutations';
    SELECT 'block_number', value FROM system.zookeeper WHERE path = '$TABLE_PATH' AND name = 'block_number';
    SELECT 'r1', count(), sum(v) FROM r1;
    SELECT 'r2', count(), sum(v) FROM r2;
    SELECT 'r3', count(), sum(v) FROM r3;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
    DROP TABLE r3 SYNC;
"
