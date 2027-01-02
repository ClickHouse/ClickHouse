#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: custom disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The server's `merge_tree` defaults name the implicit storage policy `__<disk>` of a custom disk. A table
# created without settings uses that policy, so it has to keep the disk registered: dropping the table that
# defined the disk must not take the disk and its policy away from it.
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
CREATE TABLE test.dependent (x UInt8) ENGINE = MergeTree ORDER BY x;
INSERT INTO test.dependent VALUES (1);
DROP TABLE test.defining SYNC;
SELECT 'disks after dropping the defining table', count() FROM system.disks WHERE name = '$disk';
INSERT INTO test.dependent VALUES (2);
SELECT 'rows', count() FROM test.dependent;
DROP TABLE test.dependent SYNC;
SELECT 'disks after dropping all tables', count() FROM system.disks WHERE name = '$disk';
"

rm -rf "$work"
