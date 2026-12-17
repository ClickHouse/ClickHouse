#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: custom disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The server's `merge_tree` defaults name the implicit storage policy `__<disk>` of a custom disk. A table that ends up
# on that policy without naming it, after `RESET SETTING storage_policy` or with an unrelated `MODIFY SETTING`, has to
# keep the disk registered, and a database whose tables use the policy this way must attach again after the disk was
# released with it, with and without `lazy_load_tables`.
work="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$work"
mkdir -p "$work/blobs"
disk="d_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cat > "$work/config.xml" <<XML
<clickhouse>
    <merge_tree><storage_policy>__$disk</storage_policy></merge_tree>
    <custom_local_disks_base_directory>$work/blobs/</custom_local_disks_base_directory>
</clickhouse>
XML

$CLICKHOUSE_LOCAL --path "$work/data" --config-file "$work/config.xml" --query "
CREATE DATABASE test ENGINE = Atomic;
CREATE TABLE test.defining (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS disk = disk(name = '$disk', type = local, path = '$work/blobs/$disk/');
CREATE TABLE test.reset (x UInt8) ENGINE = MergeTree ORDER BY x SETTINGS storage_policy = '__$disk';
CREATE TABLE test.modified (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO test.reset VALUES (1);
INSERT INTO test.modified VALUES (1);
DROP TABLE test.defining SYNC;
ALTER TABLE test.reset RESET SETTING storage_policy;
ALTER TABLE test.modified MODIFY SETTING old_parts_lifetime = 100;
SELECT 'disks after the ALTERs', count() FROM system.disks WHERE name = '$disk';
INSERT INTO test.reset VALUES (2);
INSERT INTO test.modified VALUES (2);
SELECT 'rows after RESET SETTING', count() FROM test.reset;
SELECT 'rows after MODIFY SETTING', count() FROM test.modified;
DROP TABLE test.reset SYNC;
DROP TABLE test.modified SYNC;
SELECT 'disks after dropping all tables', count() FROM system.disks WHERE name = '$disk';
"

for lazy in 0 1
do
    $CLICKHOUSE_LOCAL --path "$work/data" --config-file "$work/config.xml" --query "
    CREATE DATABASE reattach ENGINE = Atomic SETTINGS lazy_load_tables = $lazy;
    CREATE TABLE reattach.z_defining (x UInt8) ENGINE = MergeTree ORDER BY x
    SETTINGS disk = disk(name = '$disk', type = local, path = '$work/blobs/$disk/');
    CREATE TABLE reattach.a_dependent (x UInt8) ENGINE = MergeTree ORDER BY x;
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
