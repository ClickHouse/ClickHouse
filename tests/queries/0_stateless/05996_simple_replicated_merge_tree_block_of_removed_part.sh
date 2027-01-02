#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test uses the path of the table in Keeper.

# A query that removes data removes the parts from the common set of parts, and then it removes the identifiers of their blocks.
# If the query is interrupted in between, the identifiers of the blocks remain, and they refer to the parts that do not exist.
# An INSERT of the same data is not a duplicate then: the data was removed, so it is inserted again.
#
# The cleanup removes the blocks of the removed parts before it removes the marker of the removed range,
# when all replicas have processed the removal, see `clearProcessedDropMarkers`. Then the blocks that are written below
# would be removed in the background. While the table r3 is detached, its replica does not process the removals,
# so the markers and the blocks stay, and the queries that remove the data wait only for the active replicas.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BLOCKS_PATH="/clickhouse/tables/${CLICKHOUSE_DATABASE}/t/blocks"

# The data is inserted with VALUES: such an INSERT is always deduplicated.
DATA="(0), (1), (2), (3), (4), (5), (6), (7), (8), (9)"

# Writes the blocks (the lines with the name and the value of a node) to Keeper again,
# as if the query that has removed the parts was interrupted before it has removed the blocks.
function restore_blocks()
{
    while IFS=$'\t' read -r name value
    do
        $CLICKHOUSE_CLIENT -q "INSERT INTO system.zookeeper (name, path, value) VALUES ('$name', '$BLOCKS_PATH', '$value')" < /dev/null
    done <<< "$1"
}

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;
    DROP TABLE IF EXISTS r3 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') PARTITION BY key % 2 ORDER BY key;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') PARTITION BY key % 2 ORDER BY key;
    CREATE TABLE r3 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r3') PARTITION BY key % 2 ORDER BY key;

    -- Two parts and two blocks.
    INSERT INTO r1 VALUES $DATA;
    SELECT 'blocks', count() FROM system.zookeeper WHERE path = '$BLOCKS_PATH';
"

BLOCKS_OF_PARTITION=$($CLICKHOUSE_CLIENT -q "SELECT name, value FROM system.zookeeper WHERE path = '$BLOCKS_PATH' AND startsWith(name, '0_') FORMAT TSV")

$CLICKHOUSE_CLIENT -q "
    -- The replica remains in Keeper, but it is not active.
    DETACH TABLE r3 SYNC;

    ALTER TABLE r1 DROP PARTITION 0 SETTINGS alter_sync = 3;
    SELECT 'blocks after a partition is removed', count() FROM system.zookeeper WHERE path = '$BLOCKS_PATH';
"

restore_blocks "$BLOCKS_OF_PARTITION"

$CLICKHOUSE_CLIENT -q "
    SELECT 'blocks, one refers to a removed part', count() FROM system.zookeeper WHERE path = '$BLOCKS_PATH';
    SELECT 'r1', count(), sum(key) FROM r1;

    -- The part of the removed partition is inserted again, the other part is a duplicate.
    INSERT INTO r1 VALUES $DATA;
    SELECT 'r1 after the data is inserted again', count(), sum(key) FROM r1;

    INSERT INTO r1 VALUES $DATA;
    SELECT 'r1 after the data is inserted once more', count(), sum(key) FROM r1;
    SELECT 'blocks', count() FROM system.zookeeper WHERE path = '$BLOCKS_PATH';
"

BLOCKS_OF_TABLE=$($CLICKHOUSE_CLIENT -q "SELECT name, value FROM system.zookeeper WHERE path = '$BLOCKS_PATH' FORMAT TSV")

$CLICKHOUSE_CLIENT -q "
    TRUNCATE TABLE r1 SETTINGS alter_sync = 3;
    SELECT 'blocks after the table is truncated', count() FROM system.zookeeper WHERE path = '$BLOCKS_PATH';
"

restore_blocks "$BLOCKS_OF_TABLE"

$CLICKHOUSE_CLIENT -q "
    SELECT 'blocks, all refer to removed parts', count() FROM system.zookeeper WHERE path = '$BLOCKS_PATH';

    -- Another replica inserts the data.
    INSERT INTO r2 VALUES $DATA;
    INSERT INTO r2 VALUES $DATA;
    SYSTEM SYNC REPLICA r1;
    SELECT 'r1 after the data is inserted into r2', count(), sum(key) FROM r1;
    SELECT 'r2', count(), sum(key) FROM r2;
    SELECT 'blocks', count() FROM system.zookeeper WHERE path = '$BLOCKS_PATH';

    ATTACH TABLE r3;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
    DROP TABLE r3 SYNC;
"
