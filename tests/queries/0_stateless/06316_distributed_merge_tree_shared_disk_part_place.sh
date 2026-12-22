#!/usr/bin/env bash
# Tags: zookeeper, no-shared-merge-tree, no-replicated-database, no-object-storage
# no-shared-merge-tree: the test is about another table engine.
# no-replicated-database: the test creates replicas of a table in one server.
# no-object-storage: the test defines a local disk for its tables.

# A query that is processed by many replicas divides the parts on a shared disk between all working replicas.
# The replica that has received the query tells the other replicas where such a part is on the disk
# (in the `distributed_merge_tree_parts_to_read` setting), and a replica reads a part only from the directory
# of the table of one of its replicas: nothing else on the disk can be read as a part of the table.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE_PATH="/clickhouse/tables/$CLICKHOUSE_DATABASE/t"
DISK="shared_disk_$CLICKHOUSE_DATABASE"
DISK_SETTING="disk = disk(name = '$DISK', type = 'local', path = '${CLICKHOUSE_DISKS_FILES}/$DISK/')"

$CLICKHOUSE_CLIENT --enable_distributed_merge_tree 1 -q "
    DROP TABLE IF EXISTS r1 SYNC;
    DROP TABLE IF EXISTS r2 SYNC;
    DROP TABLE IF EXISTS r3 SYNC;
    DROP TABLE IF EXISTS other;

    CREATE TABLE r1 (k UInt64, v String) ENGINE = DistributedMergeTree('$TABLE_PATH', 'r1') ORDER BY k
        SETTINGS distributed_replicas_per_part = 2, distributed_shared_disks = '$DISK', max_replicated_merges_in_queue = 0, $DISK_SETTING;
    CREATE TABLE r2 (k UInt64, v String) ENGINE = DistributedMergeTree('$TABLE_PATH', 'r2') ORDER BY k
        SETTINGS distributed_replicas_per_part = 2, distributed_shared_disks = '$DISK', max_replicated_merges_in_queue = 0;
    CREATE TABLE r3 (k UInt64, v String) ENGINE = DistributedMergeTree('$TABLE_PATH', 'r3') ORDER BY k
        SETTINGS distributed_replicas_per_part = 2, distributed_shared_disks = '$DISK', max_replicated_merges_in_queue = 0;

    -- A table of another engine on the same disk.
    CREATE TABLE other (k UInt64) ENGINE = MergeTree ORDER BY k SETTINGS $DISK_SETTING;

    SYSTEM STOP MERGES r1;
    SYSTEM STOP MERGES other;
    INSERT INTO r1 SELECT number, toString(number) FROM numbers(1000);
    INSERT INTO r1 SELECT 1000 + number, toString(number) FROM numbers(1000);
    INSERT INTO r1 SELECT 2000 + number, toString(number) FROM numbers(1000);
    INSERT INTO r1 SELECT 3000 + number, toString(number) FROM numbers(1000);
    INSERT INTO other SELECT number FROM numbers(77);

    SYSTEM SYNC REPLICA r2;
    SYSTEM SYNC REPLICA r3;
"

$CLICKHOUSE_CLIENT -q "
    SELECT 'The replicas that do not have the parts read them from the shared disk';
    SELECT table, count() FROM system.parts WHERE database = currentDatabase() AND table IN ('r1', 'r2', 'r3') AND active GROUP BY table ORDER BY table;

    SELECT 'The queries are processed by all replicas';
    SELECT 'r1', count(), sum(k), uniqExact(v) FROM r1;
    SELECT 'r2', count(), sum(k), uniqExact(v) FROM r2;
    SELECT 'r3', count(), sum(k), uniqExact(v) FROM r3;
"

# The place of a part of the first replica on the disk, relative to the disk.
DISK_PATH=$($CLICKHOUSE_CLIENT -q "SELECT path FROM system.disks WHERE name = '$DISK'")
PART_PATH=$($CLICKHOUSE_CLIENT -q "SELECT replaceOne(path, '$DISK_PATH', '') FROM system.parts WHERE database = currentDatabase() AND table = 'r1' AND name = 'all_0_0_0' AND active")
OTHER_PART=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.parts WHERE database = currentDatabase() AND table = 'other' AND active")
OTHER_PATH=$($CLICKHOUSE_CLIENT -q "SELECT replaceOne(path, '$DISK_PATH', '') FROM system.parts WHERE database = currentDatabase() AND table = 'other' AND active")

parts_to_read()
{
    # The path of the table in Keeper, a line feed, then the part with its disk and its path, separated by tabs.
    printf '%s\n%s\t%s\t%s' "$TABLE_PATH" "$1" "$2" "$3"
}

echo 'A part of the first replica is read by the second replica from its place on the shared disk'
$CLICKHOUSE_CLIENT --distributed_merge_tree_parts_to_read "$(parts_to_read all_0_0_0 "$DISK" "$PART_PATH")" -q "SELECT count(), sum(k) FROM r2"

echo 'A part of another table on the same disk is not read'
$CLICKHOUSE_CLIENT --distributed_merge_tree_parts_to_read "$(parts_to_read "$OTHER_PART" "$DISK" "$OTHER_PATH")" -q "SELECT count() FROM r2" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'

echo 'A directory of another table under the name of a part of this table is not read'
$CLICKHOUSE_CLIENT --distributed_merge_tree_parts_to_read "$(parts_to_read all_0_0_0 "$DISK" "$(dirname "$OTHER_PATH")/all_0_0_0/")" -q "SELECT count() FROM r2" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'

echo 'A path that leaves the directory of the table is not read'
$CLICKHOUSE_CLIENT --distributed_merge_tree_parts_to_read "$(parts_to_read all_0_0_0 "$DISK" "$(dirname "$PART_PATH")/../all_0_0_0/")" -q "SELECT count() FROM r2" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'

echo 'A disk that is not a shared disk of the table is not read'
$CLICKHOUSE_CLIENT --distributed_merge_tree_parts_to_read "$(parts_to_read all_0_0_0 default "$PART_PATH")" -q "SELECT count() FROM r2" 2>&1 | grep -o -m1 'BAD_ARGUMENTS'

$CLICKHOUSE_CLIENT -q "
    DROP TABLE r1 SYNC;
    DROP TABLE r2 SYNC;
    DROP TABLE r3 SYNC;
    DROP TABLE other;
"
