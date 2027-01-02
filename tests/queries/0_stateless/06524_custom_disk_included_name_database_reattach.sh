#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: custom disk

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `include` of a disk definition can supply the name of the disk. When the tables of a database are loaded, a table
# that refers to such a disk by name (here through its implicit storage policy `__<name>`) is loaded after the table that
# defines the disk, as with a disk whose name is given directly.
work="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$work"
mkdir -p "$work/blobs" "$work/cache"
inner="inner_${CLICKHOUSE_TEST_UNIQUE_NAME}"
cache="cache_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cat > "$work/substitutions.xml" <<XML
<clickhouse>
    <cache_details>
        <name>$cache</name>
        <path>$work/cache/shared/</path>
        <max_size>1Mi</max_size>
        <max_file_segment_size>256Ki</max_file_segment_size>
        <boundary_alignment>256Ki</boundary_alignment>
    </cache_details>
</clickhouse>
XML

cat > "$work/config.xml" <<XML
<clickhouse>
    <include_from>$work/substitutions.xml</include_from>
    <custom_local_disks_base_directory>$work/blobs/</custom_local_disks_base_directory>
    <custom_cached_disks_base_directory>$work/cache/</custom_cached_disks_base_directory>
</clickhouse>
XML

$CLICKHOUSE_LOCAL --path "$work/data" --config-file "$work/config.xml" --dynamic_disk_allow_include 1 --query "
SET database_atomic_wait_for_drop_and_detach_synchronously = 1;
CREATE DATABASE test ENGINE = Atomic;
CREATE TABLE test.z_base (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS disk = disk(name = '$inner', type = local_blob_storage, path = '$work/blobs/inner/');
CREATE TABLE test.z_cache (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS disk = disk(type = cache, disk = '$inner', include = 'cache_details');
CREATE TABLE test.a_policy (x UInt8) ENGINE = MergeTree ORDER BY x
SETTINGS storage_policy = '__$cache';
INSERT INTO test.a_policy VALUES (1);
DETACH DATABASE test;
SELECT 'disks after DETACH DATABASE', count() FROM system.disks WHERE name IN ('$inner', '$cache');
ATTACH DATABASE test;
SELECT 'rows', count() FROM test.a_policy;
DROP DATABASE test SYNC;
"

rm -rf "$work"
