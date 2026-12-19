#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: creates a custom object-storage disk
# Tag no-replicated-database: every replica would create the disk over the same absolute path, so the blobs found under the root would belong to either replica
# Tag no-shared-merge-tree: SharedMergeTree does not write the blobs of the table to the disk of the `disk` setting

# A `Delete` of a local object storage that fails is still recorded in `system.blob_storage_log`, with the
# error code of the failed removal instead of 0. `error_code` of
# docs/reference/system-tables/blob_storage_log.mdx: "Error code of the operation. 0 if there was no error."
#
# Two tables share one local object storage. The first one is dropped as it is: every one of its blobs is
# removed and recorded with `error_code = 0`. One blob of the second one is replaced by an empty directory
# before the drop; `unlink` can never remove a directory, so exactly that one blob is recorded with a
# non-zero `error_code`. The blobs are removed in background, so `SYSTEM WAIT BLOBS CLEANUP` after a drop waits
# for their removal, and the events are already written when it returns: nothing has to be polled for.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Every blob under the root must belong to this test's tables, so the fuzzer must not copy them as `__fuzz_N` tables;
# and a table that the stress test leaves behind must not be loaded after a restart, so they live in a Memory database.
CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --ast_fuzzer_any_query=0"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE IF EXISTS ${CLICKHOUSE_DATABASE_1}; CREATE DATABASE ${CLICKHOUSE_DATABASE_1} ENGINE = Memory" || exit 1
CLICKHOUSE_CLIENT=${CLICKHOUSE_CLIENT/--database=$CLICKHOUSE_DATABASE/--database=$CLICKHOUSE_DATABASE_1}

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"
# The `path` of a custom local disk must be inside `custom_local_disks_base_directory`, which is
# `CLICKHOUSE_DISKS_FILES` in tests. The `_blobs` suffix keeps the root of the object storage apart from
# `${CLICKHOUSE_DISKS_FILES%/}/${disk_name}/`, which is where the `local` metadata of the disk goes
# (`registerMetadataStorageFromDisk`), the same precaution as in
# 05227_local_object_storage_keeps_its_root.sh. Without it the files counted below could be metadata files.
disk_root="${CLICKHOUSE_DISKS_FILES%/}/${disk_name}_blobs"

disk_definition="disk(
        name = '${disk_name}',
        type = 'local_blob_storage',
        path = '${disk_root}/')"

# Part one: a drop that removes every blob of the table it drops.
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE healthy (a Int32) ENGINE = MergeTree ORDER BY a SETTINGS disk = ${disk_definition};
    INSERT INTO healthy VALUES (1);
    SELECT count() FROM healthy;
"

${CLICKHOUSE_CLIENT} --enable_blob_storage_log 1 -q "DROP TABLE healthy SYNC"
${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT BLOBS CLEANUP '${disk_name}'"

# `max_rows_to_read = 0`: every test of the run writes to this log, and the rows of this test cannot be found
# without reading the rows of the other tests.
${CLICKHOUSE_CLIENT} -q "
    SYSTEM FLUSH LOGS blob_storage_log;

    SELECT 'deletes that failed before a blob was replaced', countIf(error_code != 0) FROM system.blob_storage_log
    WHERE event_type = 'Delete'
        AND startsWith(remote_path, '${disk_root}/') AND event_date >= yesterday()
    SETTINGS max_rows_to_read = 0;
"

# The cleanup was waited for, and no removal failed, so every blob of the table is gone.
echo "blobs left under the root: $(find "${disk_root}" -type f | wc -l)"

# Part two: the same drop, with one blob replaced by a directory that `unlink` cannot remove.
${CLICKHOUSE_CLIENT} -q "
    CREATE TABLE broken (a Int32) ENGINE = MergeTree ORDER BY a SETTINGS disk = ${disk_definition};
    INSERT INTO broken VALUES (1);
    SELECT count() FROM broken;
"

victim=$(find "${disk_root}" -type f | sort | head -1)
rm "${victim}"
mkdir "${victim}"

# A disk is unregistered together with the last table using it, so an empty table on the same disk keeps it
# registered past the drop of `broken`, for `SYSTEM WAIT BLOBS CLEANUP` below. It is created only now, so
# that the planted blob is one of `broken`.
${CLICKHOUSE_CLIENT} -q "CREATE TABLE holder (a Int32) ENGINE = MergeTree ORDER BY a SETTINGS disk = ${disk_definition}"

${CLICKHOUSE_CLIENT} --enable_blob_storage_log 1 -q "DROP TABLE broken SYNC"
${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT BLOBS CLEANUP '${disk_name}'"

${CLICKHOUSE_CLIENT} -q "
    SYSTEM FLUSH LOGS blob_storage_log;

    SELECT 'blobs whose delete failed', uniqExact(remote_path) FROM system.blob_storage_log
    WHERE event_type = 'Delete' AND error_code != 0
        AND startsWith(remote_path, '${disk_root}/') AND event_date >= yesterday()
    SETTINGS max_rows_to_read = 0;

    SELECT 'the failed delete is the planted blob', min(remote_path = '${victim}') FROM system.blob_storage_log
    WHERE event_type = 'Delete' AND error_code != 0
        AND startsWith(remote_path, '${disk_root}/') AND event_date >= yesterday()
    SETTINGS max_rows_to_read = 0;
"

# Nothing is asserted from here on: let the directory go again and wait for the retried removal, so that the
# disk is left empty and the background removal has nothing left to retry.
rmdir "${victim}"
${CLICKHOUSE_CLIENT} -q "SYSTEM WAIT BLOBS CLEANUP '${disk_name}'; DROP TABLE holder SYNC"
${CLICKHOUSE_CLIENT} -q "DROP DATABASE ${CLICKHOUSE_DATABASE_1} SYNC"
