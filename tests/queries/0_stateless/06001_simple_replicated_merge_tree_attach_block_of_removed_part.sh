#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test uses the path of the table in Keeper.

# A part is attached with the identifier of a block, so that a part that is attached to several replicas is attached only once.
# A query that removes data removes the parts from the common set of parts, and then it removes the identifiers of their blocks.
# If the query is interrupted in between, the block remains, and it refers to a part that does not exist.
# The part is not a duplicate then: it is attached again.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

BLOCKS_PATH="/clickhouse/tables/${CLICKHOUSE_DATABASE}/t/blocks"

$CLICKHOUSE_CLIENT --enable_simple_replicated_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;

    CREATE TABLE r1 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r1') ORDER BY key;
    CREATE TABLE r2 (key UInt64) ENGINE = SimpleReplicatedMergeTree('/clickhouse/tables/{database}/t', 'r2') ORDER BY key;

    INSERT INTO r1 VALUES (1);
    ALTER TABLE r1 DETACH PARTITION tuple() SETTINGS alter_sync = 2;
    ALTER TABLE r1 ATTACH PARTITION tuple();
    SELECT 'r1 after the part is attached', count() FROM r1;
    SELECT 'blocks', count() FROM system.zookeeper WHERE path = '$BLOCKS_PATH';
"

BLOCKS=$($CLICKHOUSE_CLIENT -q "SELECT name, value FROM system.zookeeper WHERE path = '$BLOCKS_PATH' FORMAT TSV")

# The cleanup removes the blocks of the removed parts before it removes the marker of the removed range,
# when all replicas have processed the removal, see `clearProcessedDropMarkers`. Then the block that is written below
# would be removed in the background. While the table r2 is detached, its replica does not process the removal,
# so the marker and the block stay.
$CLICKHOUSE_CLIENT -q "
    DETACH TABLE r2;
    ALTER TABLE r1 DETACH PARTITION tuple() SETTINGS alter_sync = 1;
    SELECT 'blocks after the partition is detached', count() FROM system.zookeeper WHERE path = '$BLOCKS_PATH';
"

# The block is written to Keeper again, as if the query that has detached the partition was interrupted before it has removed the block.
while IFS=$'\t' read -r name value
do
    $CLICKHOUSE_CLIENT -q "INSERT INTO system.zookeeper (name, path, value) VALUES ('$name', '$BLOCKS_PATH', '$value')" < /dev/null
done <<< "$BLOCKS"

$CLICKHOUSE_CLIENT -q "
    SELECT 'blocks, one refers to a removed part', count() FROM system.zookeeper WHERE path = '$BLOCKS_PATH';

    ALTER TABLE r1 ATTACH PARTITION tuple();
    SELECT 'r1 after the part is attached again', count() FROM r1;
    SELECT 'detached parts of r1', count() FROM system.detached_parts WHERE database = currentDatabase() AND table = 'r1';
    SELECT 'blocks', count() FROM system.zookeeper WHERE path = '$BLOCKS_PATH';

    ATTACH TABLE r2;
    SYSTEM SYNC REPLICA r2;
    SELECT 'r2', count() FROM r2;

    -- The same part on another replica is still a duplicate of the part that is in the table.
    ALTER TABLE r2 DETACH PARTITION tuple() SETTINGS alter_sync = 2;
    INSERT INTO r1 VALUES (2);
    ALTER TABLE r1 ATTACH PARTITION tuple();
    ALTER TABLE r2 ATTACH PARTITION tuple();
    SYSTEM SYNC REPLICA r1;
    SYSTEM SYNC REPLICA r2;
    SELECT 'r1 after the part is attached on both replicas', count(), sum(key) FROM r1;
    SELECT 'r2 after the part is attached on both replicas', count(), sum(key) FROM r2;

    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
"
