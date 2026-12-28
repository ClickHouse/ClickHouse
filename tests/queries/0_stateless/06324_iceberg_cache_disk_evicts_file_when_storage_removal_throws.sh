#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
# A file is evicted from every cache layer of the disk when the object storage removes it and then throws.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -eo pipefail

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${WORK_DIR}"
mkdir -p "${WORK_DIR}"
trap 'rm -rf "${WORK_DIR}"' EXIT

# Two cache layers over a local object storage. With `plain` metadata the path of the disk is the path of its objects.
# The caches are in the directory of the test: `clickhouse-local --tmp` removes its own directory before it destroys the caches
# and a debug or sanitizer build then aborts on the missing files.
cat > "${WORK_DIR}/config.xml" <<EOF
<clickhouse>
    <filesystem_caches_path>${WORK_DIR}/caches/</filesystem_caches_path>
    <storage_configuration>
        <disks>
            <storage>
                <type>object_storage</type>
                <object_storage_type>local</object_storage_type>
                <metadata_type>plain</metadata_type>
                <path>${WORK_DIR}/storage/</path>
            </storage>
            <inner_cache>
                <type>cache</type>
                <disk>storage</disk>
                <path>inner_cache/</path>
                <max_size>100Mi</max_size>
                <cache_on_write_operations>1</cache_on_write_operations>
            </inner_cache>
            <outer_cache>
                <type>cache</type>
                <disk>inner_cache</disk>
                <path>outer_cache/</path>
                <max_size>100Mi</max_size>
                <cache_on_write_operations>1</cache_on_write_operations>
            </outer_cache>
        </disks>
    </storage_configuration>
    <allowed_disks_for_table_engines>outer_cache</allowed_disks_for_table_engines>
</clickhouse>
EOF

# $1: table name, $2: statement run right before expire_snapshots.
# The second snapshot drops partition 2, so expiring the first one deletes one data file, one manifest and one manifest list.
# The pause makes the first snapshot older than the retention period.
# Each case starts with empty caches.
expire()
{
    rm -rf "${WORK_DIR}/caches"
    ${CLICKHOUSE_LOCAL} --config-file "${WORK_DIR}/config.xml" --allow_insert_into_iceberg=1 --allow_expire_snapshots=1 --enable_filesystem_cache_on_write_operations=1 -q "
        CREATE TABLE t (id Int64, p Int64) ENGINE = IcebergLocal('$1/') PARTITION BY p
            SETTINGS disk = 'outer_cache', allow_experimental_iceberg_compaction = 0;
        INSERT INTO t VALUES (1, 1), (2, 2);
        ALTER TABLE t DROP PARTITION 2;
        SELECT sleep(0.1) FORMAT Null;
        $2
        ALTER TABLE t EXECUTE expire_snapshots(retention_period = '1ms', retain_last = 1);
        SELECT cache_name, count() FROM system.filesystem_cache GROUP BY cache_name ORDER BY cache_name;" | grep -E "^(failed|inner_cache|outer_cache)"
    echo "files in the storage: $(find "${WORK_DIR}/storage/$1" -type f | wc -l)"
}

echo "all deletes succeed"
expire t1 ""
echo "the storage removes the first file and throws"
expire t2 "SYSTEM ENABLE FAILPOINT local_object_storage_network_error_during_remove;"
