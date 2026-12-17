#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Iceberg and custom disks

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A data lake table on a custom `cache` disk (`SETTINGS disk = '<name>'`) works through a copy of the disk's object storage,
# which looks the cache up by the disk's name. The table keeps the disk registered, so dropping the table that defined the
# disk does not remove the name of the cache, even while another disk shares the same cache.
work="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "$work"
mkdir -p "$work/objects" "$work/cache"
cache_a="cache_a_${CLICKHOUSE_TEST_UNIQUE_NAME}"
cache_b="cache_b_${CLICKHOUSE_TEST_UNIQUE_NAME}"
base="base_${CLICKHOUSE_TEST_UNIQUE_NAME}"

cat > "$work/config.xml" <<XML
<clickhouse>
    <allowed_disks_for_table_engines>$cache_a</allowed_disks_for_table_engines>
    <custom_local_disks_base_directory>$work/objects/</custom_local_disks_base_directory>
    <custom_cached_disks_base_directory>$work/cache/</custom_cached_disks_base_directory>
</clickhouse>
XML

$CLICKHOUSE_LOCAL --path "$work/data" --config-file "$work/config.xml" --query "
SET allow_insert_into_iceberg = 1;
SET enable_filesystem_cache_on_write_operations = 1;
CREATE TABLE holder_a (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = disk(name = '$cache_a', type = cache,
    disk = disk(name = '$base', type = object_storage, object_storage_type = local,
        metadata_type = plain_rewritable, path = '$work/objects/'),
    path = 'shared/', max_size = '10Mi', max_file_segment_size = '256Ki', boundary_alignment = '256Ki');
CREATE TABLE holder_b (x UInt64) ENGINE = MergeTree ORDER BY x
SETTINGS disk = disk(name = '$cache_b', type = cache, disk = '$base',
    path = 'shared/', max_size = '10Mi', max_file_segment_size = '256Ki', boundary_alignment = '256Ki');
CREATE TABLE lake (k Int64) ENGINE = IcebergLocal(path = 'lake') SETTINGS disk = '$cache_a';
INSERT INTO lake VALUES (1);
DROP TABLE holder_a SYNC;
SELECT 'disks after dropping the defining table', count() FROM system.disks WHERE name = '$cache_a';
INSERT INTO lake VALUES (2);
SELECT 'rows', count() FROM lake;
DROP TABLE lake SYNC;
SELECT 'disks after dropping the data lake table', count() FROM system.disks WHERE name = '$cache_a';
DROP TABLE holder_b SYNC;
"

rm -rf "$work"
