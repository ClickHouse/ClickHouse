#!/usr/bin/env bash
# Tags: zookeeper, no-replicated-database, no-shared-merge-tree
# no-replicated-database: the test uses explicit ZooKeeper paths, FETCH PARTITION and SYSTEM RESTORE REPLICA.

# A part enters a table from `detached` (ATTACH PART / PARTITION, also after FETCH PARTITION) or from a backup (RESTORE)
# only if its `share_nested_offsets` layout is the one of the table: the setting decides the file names of the array
# sizes of a dotted `Array` or `Map` column, and the table would not find them.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

zk="/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}"
wide="min_bytes_for_wide_part = 0, min_rows_for_wide_part = 0, min_bytes_for_full_part_storage = 0"
compact="min_bytes_for_wide_part = '10G', min_rows_for_wide_part = 1000000000, min_bytes_for_full_part_storage = 0"
columns="id UInt64, \`n.a\` Array(UInt64), \`n.c\` Array(String)"
backup="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}')"
backup_map="Disk('backups', '${CLICKHOUSE_TEST_UNIQUE_NAME}_map')"

# Wide parts with own sizes, fetched into a table that shares them.
$CLICKHOUSE_CLIENT -m -q "
CREATE TABLE src_unshared ($columns) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/src_unshared', 'r1') ORDER BY id SETTINGS share_nested_offsets = 0, $wide;
CREATE TABLE dst_shared ($columns) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/dst_shared', 'r1') ORDER BY id SETTINGS share_nested_offsets = 1, $wide;
INSERT INTO src_unshared VALUES (0, [1, 2], ['p', 'q']), (1, [3], ['r']);
ALTER TABLE dst_shared FETCH PARTITION tuple() FROM '$zk/src_unshared';
ALTER TABLE dst_shared ATTACH PARTITION tuple(); -- { serverError BAD_ARGUMENTS }
"
part=$($CLICKHOUSE_CLIENT -q "SELECT name FROM system.detached_parts WHERE database = currentDatabase() AND table = 'dst_shared'")
$CLICKHOUSE_CLIENT -m -q "
ALTER TABLE dst_shared ATTACH PART '$part'; -- { serverError BAD_ARGUMENTS }
SELECT 'wide unshared -> shared', count() FROM dst_shared;
SELECT 'still detached', name = '$part' FROM system.detached_parts WHERE database = currentDatabase() AND table = 'dst_shared';
"

# Compact parts with shared sizes, fetched into a table with own sizes.
$CLICKHOUSE_CLIENT -m -q "
CREATE TABLE src_shared ($columns) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/src_shared', 'r1') ORDER BY id SETTINGS share_nested_offsets = 1, $compact;
CREATE TABLE dst_unshared ($columns) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/dst_unshared', 'r1') ORDER BY id SETTINGS share_nested_offsets = 0, $compact;
INSERT INTO src_shared VALUES (0, [1, 2], ['p', 'q']), (1, [3], ['r']);
ALTER TABLE dst_unshared FETCH PARTITION tuple() FROM '$zk/src_shared';
ALTER TABLE dst_unshared ATTACH PARTITION tuple(); -- { serverError BAD_ARGUMENTS }
SELECT 'compact shared -> unshared', count() FROM dst_unshared;
"

# Compact parts with own sizes: refused by a table that shares them, attached by a table with own sizes.
$CLICKHOUSE_CLIENT -m -q "
CREATE TABLE src_compact_unshared ($columns) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/src_compact_unshared', 'r1') ORDER BY id SETTINGS share_nested_offsets = 0, $compact;
CREATE TABLE dst_compact_shared ($columns) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/dst_compact_shared', 'r1') ORDER BY id SETTINGS share_nested_offsets = 1, $compact;
CREATE TABLE dst_compact_unshared_2 ($columns) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/dst_compact_unshared_2', 'r1') ORDER BY id SETTINGS share_nested_offsets = 0, $compact;
INSERT INTO src_compact_unshared VALUES (0, [1, 2], ['p', 'q']), (1, [3], ['r']);
SELECT 'compact source', part_type FROM system.parts WHERE database = currentDatabase() AND table = 'src_compact_unshared' AND active;
ALTER TABLE dst_compact_shared FETCH PARTITION tuple() FROM '$zk/src_compact_unshared';
ALTER TABLE dst_compact_shared ATTACH PARTITION tuple(); -- { serverError BAD_ARGUMENTS }
SELECT 'compact unshared -> shared', count() FROM dst_compact_shared;
ALTER TABLE dst_compact_unshared_2 FETCH PARTITION tuple() FROM '$zk/src_compact_unshared';
ALTER TABLE dst_compact_unshared_2 ATTACH PARTITION tuple();
SELECT 'compact unshared -> unshared', id, n.a, n.c FROM dst_compact_unshared_2 ORDER BY id;
"

# The same layout attaches.
$CLICKHOUSE_CLIENT -m -q "
CREATE TABLE dst_unshared_2 ($columns) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/dst_unshared_2', 'r1') ORDER BY id SETTINGS share_nested_offsets = 0, $wide;
ALTER TABLE dst_unshared_2 FETCH PARTITION tuple() FROM '$zk/src_unshared';
ALTER TABLE dst_unshared_2 ATTACH PARTITION tuple();
SELECT 'unshared -> unshared', id, n.a, n.c FROM dst_unshared_2 ORDER BY id;
"

# RESTORE into an existing table with the other layout, and into a new table.
$CLICKHOUSE_CLIENT -m -q "
CREATE TABLE b ($columns) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 0, $wide;
INSERT INTO b VALUES (0, [1, 2], ['p', 'q']), (1, [3], ['r']);
BACKUP TABLE b TO $backup FORMAT Null;
CREATE TABLE r ($columns) ENGINE = MergeTree ORDER BY id SETTINGS share_nested_offsets = 1, $wide;
RESTORE TABLE b AS r FROM $backup SETTINGS allow_different_table_def = 1 FORMAT Null; -- { serverError BAD_ARGUMENTS }
SELECT 'restore unshared -> shared', count() FROM r;
RESTORE TABLE b AS r_new FROM $backup FORMAT Null;
SELECT 'restore into a new table', id, n.a, n.c FROM r_new ORDER BY id;
"

# A dotted Map column has the sizes of its nested Array (a Map with buckets keeps them per bucket, not renamed).
basic_map="map_serialization_version = 'basic', map_serialization_version_for_zero_level_parts = 'basic'"
$CLICKHOUSE_CLIENT -m -q "
CREATE TABLE map_unshared (id UInt64, \`m.k\` Map(String, UInt64)) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/map_unshared', 'r1') ORDER BY id SETTINGS share_nested_offsets = 0, $wide, $basic_map;
CREATE TABLE map_shared (id UInt64, \`m.k\` Map(String, UInt64)) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/map_shared', 'r1') ORDER BY id SETTINGS share_nested_offsets = 1, $wide, $basic_map;
INSERT INTO map_unshared VALUES (0, {'a': 1, 'b': 2}), (1, {'c': 3});
ALTER TABLE map_shared FETCH PARTITION tuple() FROM '$zk/map_unshared';
ALTER TABLE map_shared ATTACH PARTITION tuple(); -- { serverError BAD_ARGUMENTS }
BACKUP TABLE map_unshared TO $backup_map FORMAT Null;
RESTORE TABLE map_unshared AS map_shared FROM $backup_map SETTINGS allow_different_table_def = 1 FORMAT Null; -- { serverError BAD_ARGUMENTS }
SELECT 'map unshared -> shared', count() FROM map_shared;
"

# A projection stores a computed column whose name has a dot, which the parent part does not have.
projection="PROJECTION p (SELECT id, [x + 0.5] WHERE x > 0 ORDER BY id)"
$CLICKHOUSE_CLIENT -m -q "
CREATE TABLE proj_unshared (id UInt64, x UInt64, $projection) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/proj_unshared', 'r1') ORDER BY id SETTINGS share_nested_offsets = 0, $wide;
CREATE TABLE proj_shared (id UInt64, x UInt64, $projection) ENGINE = ReplicatedMergeTree('/clickhouse/tables/${CLICKHOUSE_TEST_ZOOKEEPER_PREFIX}/proj_shared', 'r1') ORDER BY id SETTINGS share_nested_offsets = 1, $wide;
INSERT INTO proj_unshared VALUES (0, 0), (1, 5), (2, 7);
ALTER TABLE proj_shared FETCH PARTITION tuple() FROM '$zk/proj_unshared';
"
$CLICKHOUSE_CLIENT -q "ALTER TABLE proj_shared ATTACH PARTITION tuple()" 2>&1 | grep -c -m1 "Projection p of part .* was written with share_nested_offsets = false .*, but table ${CLICKHOUSE_DATABASE}.proj_shared .*has share_nested_offsets = true"
$CLICKHOUSE_CLIENT -q "SELECT 'projection unshared -> shared', count() FROM proj_shared"

# SYSTEM RESTORE REPLICA attaches the table's own parts again.
$CLICKHOUSE_CLIENT -q "DETACH TABLE src_unshared"
$CLICKHOUSE_KEEPER_CLIENT -q "rmr '$zk/src_unshared'"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE src_unshared"
for _ in $(seq 1 100); do
    [ "$($CLICKHOUSE_CLIENT -q "SELECT is_readonly FROM system.replicas WHERE database = currentDatabase() AND table = 'src_unshared'")" = "1" ] && break
    sleep 0.1
done
$CLICKHOUSE_CLIENT -q "SYSTEM RESTORE REPLICA src_unshared"
$CLICKHOUSE_CLIENT -q "SYSTEM SYNC REPLICA src_unshared"
$CLICKHOUSE_CLIENT -q "SELECT 'restore replica', id, n.a, n.c FROM src_unshared ORDER BY id"

$CLICKHOUSE_CLIENT -m -q "
DROP TABLE src_unshared, dst_shared, src_shared, dst_unshared, dst_unshared_2;
DROP TABLE src_compact_unshared, dst_compact_shared, dst_compact_unshared_2;
DROP TABLE b, r, r_new, map_unshared, map_shared, proj_unshared, proj_shared;
"
