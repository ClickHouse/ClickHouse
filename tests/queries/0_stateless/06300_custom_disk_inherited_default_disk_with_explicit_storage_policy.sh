#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: custom disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `disk` from the server's `merge_tree` defaults takes precedence even over an explicit `storage_policy` of a table
# (see `MergeTreeData::getStoragePolicy`). So a table with `storage_policy = 'default'` that inherits a custom disk this way
# has to keep the disk registered: dropping the table that defined the disk must not take the disk away from it,
# and with `lazy_load_tables` the defining table has to be loaded first when the dependent table is accessed.
work="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$work"
mkdir -p "$work/blobs"
disk="d_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cat > "$work/config.xml" <<XML
<clickhouse>
    <merge_tree><disk>$disk</disk></merge_tree>
    <custom_local_disks_base_directory>$work/blobs/</custom_local_disks_base_directory>
</clickhouse>
XML

$CLICKHOUSE_LOCAL --path "$work/data" --config-file "$work/config.xml" --query "
CREATE DATABASE test ENGINE = Atomic;
CREATE TABLE test.defining (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS disk = disk(name = '$disk', type = local, path = '$work/blobs/$disk/');
CREATE TABLE test.dependent (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = 'default';
INSERT INTO test.dependent VALUES (1);
DROP TABLE test.defining SYNC;
SELECT 'disks after dropping the defining table', count() FROM system.disks WHERE name = '$disk';
INSERT INTO test.dependent VALUES (2);
SELECT 'rows', count() FROM test.dependent;
DROP TABLE test.dependent SYNC;
SELECT 'disks after dropping all tables', count() FROM system.disks WHERE name = '$disk';
"

for lazy in 0 1
do
    $CLICKHOUSE_LOCAL --path "$work/data" --config-file "$work/config.xml" --query "
    CREATE DATABASE reattach ENGINE = Atomic SETTINGS lazy_load_tables = $lazy;
    CREATE TABLE reattach.z_defining (x UInt8) ENGINE = MergeTree ORDER BY x
    SETTINGS disk = disk(name = '$disk', type = local, path = '$work/blobs/$disk/');
    CREATE TABLE reattach.a_dependent (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = 'default';
    INSERT INTO reattach.z_defining VALUES (1);
    INSERT INTO reattach.a_dependent VALUES (1), (2);
    DETACH DATABASE reattach;
    SELECT 'lazy_load_tables = $lazy, disks after DETACH DATABASE', count() FROM system.disks WHERE name = '$disk';
    ATTACH DATABASE reattach;
    SELECT 'lazy_load_tables = $lazy, rows in the dependent table', count() FROM reattach.a_dependent;
    SELECT 'lazy_load_tables = $lazy, rows in the defining table', count() FROM reattach.z_defining;
    DROP DATABASE reattach SYNC;
    SELECT 'lazy_load_tables = $lazy, disks after DROP DATABASE', count() FROM system.disks WHERE name = '$disk';
    "
done

rm -rf "$work"
