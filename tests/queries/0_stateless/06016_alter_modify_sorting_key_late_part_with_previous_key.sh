#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-replicated-database, no-shared-merge-tree
# no-parallel, no-fasttest: a fail point that pauses every mutation of a MergeTree table
# no-replicated-database: the queries of a Replicated database are executed one by one, so nothing runs while a query is paused
# no-shared-merge-tree: the test is about the block numbers of MergeTree

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A mutation cannot change a column of a previous sorting key while the table has data parts with that key, and ALTER
# cannot change such a column or set a TTL for it. A part with a previous sorting key can appear later, though:
# an INSERT writes a part with the keys that the table had when it started, and ATTACH brings a detached part back.
# The mutation covers the parts with lower block numbers, so the parts are looked at again when the mutation
# (also the one of ALTER) has got its version. Here the mutation is paused right before that, and the part is attached.

FAILPOINT="mt_mutation_pause_before_block_allocation"

CLIENT="$CLICKHOUSE_CLIENT --allow_experimental_modify_sorting_key 1"

function cleanup()
{
    $CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT" 2>/dev/null
    wait
}
trap cleanup EXIT

$CLIENT -q "
    DROP TABLE IF EXISTS t_late_part_mutation;
    DROP TABLE IF EXISTS t_late_part_alter;
    DROP TABLE IF EXISTS t_late_part_alter_ttl;
    DROP TABLE IF EXISTS t_late_part_ttl;
"

# Creates a table without parts whose sorting key was changed from x to a, and with a detached part sorted by x.
function create_table()
{
    $CLIENT -q "
        CREATE TABLE $1 (x UInt64, a UInt64, d DateTime, v UInt64) ENGINE = MergeTree ORDER BY x
        SETTINGS merge_parts_with_previous_sorting_key = 0;

        INSERT INTO $1 SELECT number, 10 - number, '2100-01-01 00:00:00', 0 FROM numbers(10);
        ALTER TABLE $1 DETACH PARTITION tuple();
        ALTER TABLE $1 MODIFY ORDER BY a;
    "
}

# Runs the query, which is paused when its mutation is about to get its version, and attaches the part meanwhile.
# $1: the table; $2: the query.
function run_with_late_part()
{
    $CLIENT -q "SYSTEM ENABLE FAILPOINT $FAILPOINT"
    $CLIENT -q "$2" 2>&1 | grep -o -m1 "ALTER_OF_COLUMN_IS_FORBIDDEN" &
    $CLIENT -q "SYSTEM WAIT FAILPOINT $FAILPOINT PAUSE"
    $CLIENT -q "ALTER TABLE $1 ATTACH PARTITION tuple()"
    $CLIENT -q "SYSTEM DISABLE FAILPOINT $FAILPOINT"
    wait

    # The file of a mutation would be loaded again here.
    $CLIENT -q "
        DETACH TABLE $1;
        ATTACH TABLE $1;
        SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = '$1';
        SELECT name, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = '$1' AND active ORDER BY name;
        SELECT name, type FROM system.columns WHERE database = currentDatabase() AND table = '$1' AND name = 'x';
        SELECT position(create_table_query, 'TTL') > 0 AS has_ttl FROM system.tables WHERE database = currentDatabase() AND name = '$1';
        SELECT count(), sum(x) FROM $1;
    "
}

echo "-- a mutation of a column of the previous sorting key, and a part with that key which appears before the mutation has its version"
create_table t_late_part_mutation
run_with_late_part t_late_part_mutation "ALTER TABLE t_late_part_mutation UPDATE x = x + 1 WHERE 1"

echo "-- with the part in the table, the mutation is refused at once, and it is accepted when the part is rewritten"
$CLIENT -q "ALTER TABLE t_late_part_mutation UPDATE x = x + 1 WHERE 1" 2>&1 | grep -o -m1 "CANNOT_UPDATE_COLUMN"
$CLIENT -q "
    OPTIMIZE TABLE t_late_part_mutation FINAL;
    ALTER TABLE t_late_part_mutation UPDATE x = x + 1 WHERE 1 SETTINGS mutations_sync = 2;
    SELECT name, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_late_part_mutation' AND active ORDER BY name;
    SELECT count(), sum(x) FROM t_late_part_mutation;
"

echo "-- ALTER of a column of the previous sorting key"
create_table t_late_part_alter
run_with_late_part t_late_part_alter "ALTER TABLE t_late_part_alter MODIFY COLUMN x String"

echo "-- ALTER that sets a TTL for a column of the previous sorting key"
create_table t_late_part_alter_ttl
run_with_late_part t_late_part_alter_ttl "ALTER TABLE t_late_part_alter_ttl MODIFY COLUMN x UInt64 TTL d + INTERVAL 1 DAY"

echo "-- a part with the previous sorting key that appears when a column of that key has a TTL already"
create_table t_late_part_ttl
$CLIENT -q "
    SYSTEM STOP TTL MERGES t_late_part_ttl;
    ALTER TABLE t_late_part_ttl MODIFY COLUMN x UInt64 TTL d + INTERVAL 1 DAY;
    ALTER TABLE t_late_part_ttl ATTACH PARTITION tuple();
    SELECT name, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_late_part_ttl' AND active ORDER BY name;
"

echo "-- MATERIALIZE TTL would change the key column of the part"
$CLIENT -q "ALTER TABLE t_late_part_ttl MATERIALIZE TTL" 2>&1 | grep -o -m1 "ALTER_OF_COLUMN_IS_FORBIDDEN"

echo "-- and ALTER does not replace the TTL of the column with another one, but it can repeat the same TTL"
$CLIENT -q "ALTER TABLE t_late_part_ttl MODIFY COLUMN x UInt64 TTL d + INTERVAL 2 DAY" 2>&1 | grep -o -m1 "ILLEGAL_COLUMN"
$CLIENT -q "
    ALTER TABLE t_late_part_ttl MODIFY COLUMN x UInt64 COMMENT 'the same TTL' TTL d + INTERVAL 1 DAY;
    SELECT comment FROM system.columns WHERE database = currentDatabase() AND table = 't_late_part_ttl' AND name = 'x';
    SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_late_part_ttl' AND NOT is_done;
"

echo "-- a mutation that changes the column of the TTL expression only calculates the TTL of the part again, and it finishes"
$CLIENT -q "
    ALTER TABLE t_late_part_ttl UPDATE d = '2000-01-01 00:00:00' WHERE 1 SETTINGS mutations_sync = 2;
    SELECT count() FROM system.mutations WHERE database = currentDatabase() AND table = 't_late_part_ttl' AND NOT is_done;
    SELECT name, sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_late_part_ttl' AND active ORDER BY name;
    SELECT count(), sum(x), uniqExact(d) FROM t_late_part_ttl;
    SELECT count() FROM t_late_part_ttl WHERE x = 5;
"

echo "-- a merge writes the part with the sorting key of the table and applies the TTL"
$CLIENT -q "
    SYSTEM START TTL MERGES t_late_part_ttl;
    OPTIMIZE TABLE t_late_part_ttl FINAL;
    SELECT DISTINCT sorting_key_version FROM system.parts WHERE database = currentDatabase() AND table = 't_late_part_ttl' AND active;
    SELECT count(), sum(x) FROM t_late_part_ttl;
"

echo "-- then the TTL of the column can be replaced"
$CLIENT -q "
    ALTER TABLE t_late_part_ttl MODIFY COLUMN x UInt64 TTL d + INTERVAL 2 DAY;
    SELECT position(create_table_query, 'toIntervalDay(2)') > 0 FROM system.tables WHERE database = currentDatabase() AND name = 't_late_part_ttl';
"

$CLIENT -q "
    DROP TABLE t_late_part_mutation;
    DROP TABLE t_late_part_alter;
    DROP TABLE t_late_part_alter_ttl;
    DROP TABLE t_late_part_ttl;
"
