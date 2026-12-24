#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest, no-shared-merge-tree
# Tag no-parallel: test uses hardcoded table UUID and a server-global fail point
# Tag no-fasttest: test uses a fail point
# Tag no-shared-merge-tree: test uses custom disk

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT --query "SYSTEM DISABLE FAILPOINT database_atomic_commit_create_table_failure" ||:' EXIT

# Custom disks stay registered until the server restarts, so each run uses its own disk names.
LOCAL_DISK="04614_custom_disk_local_${CLICKHOUSE_DATABASE}"
OBJECT_STORAGE_DISK="04614_custom_disk_object_storage_${CLICKHOUSE_DATABASE}"

${CLICKHOUSE_CLIENT} --multiline -q "
DROP TABLE IF EXISTS test_database_atomic_commit_create_table;
SYSTEM ENABLE FAILPOINT database_atomic_commit_create_table_failure;
CREATE TABLE test_database_atomic_commit_create_table UUID '00004614-1000-4000-8000-000000000001' (n UInt64) ENGINE=MergeTree ORDER BY n; -- { serverError SYSTEM_ERROR }
CREATE TABLE test_database_atomic_commit_create_table UUID '00004614-1000-4000-8000-000000000001' (n UInt64) ENGINE=MergeTree ORDER BY n;
SELECT COUNT() FROM system.tables WHERE database=currentDatabase() AND name='test_database_atomic_commit_create_table';
DROP TABLE test_database_atomic_commit_create_table SYNC;

SYSTEM ENABLE FAILPOINT database_atomic_commit_create_table_failure;
CREATE TABLE test_database_atomic_commit_create_table UUID '00004614-1000-4000-8000-000000000001' (n UInt64)
ENGINE=MergeTree ORDER BY n
SETTINGS disk=disk(name='${LOCAL_DISK}', type=local, path='${CLICKHOUSE_DISKS_FILES}/${LOCAL_DISK}/'); -- { serverError SYSTEM_ERROR }
CREATE TABLE test_database_atomic_commit_create_table UUID '00004614-1000-4000-8000-000000000001' (n UInt64)
ENGINE=MergeTree ORDER BY n
SETTINGS disk=disk(name='${LOCAL_DISK}', type=local, path='${CLICKHOUSE_DISKS_FILES}/${LOCAL_DISK}/');
SELECT COUNT() FROM system.tables WHERE database=currentDatabase() AND name='test_database_atomic_commit_create_table';
DROP TABLE test_database_atomic_commit_create_table SYNC;

SYSTEM ENABLE FAILPOINT database_atomic_commit_create_table_failure;
CREATE TABLE test_database_atomic_commit_create_table UUID '00004614-1000-4000-8000-000000000001' (n UInt64)
ENGINE=MergeTree ORDER BY n
SETTINGS disk=disk(name='${OBJECT_STORAGE_DISK}', type=object_storage, object_storage_type=local, metadata_type=local, path='${CLICKHOUSE_DISKS_FILES}/${OBJECT_STORAGE_DISK}_blobs/'); -- { serverError SYSTEM_ERROR }
CREATE TABLE test_database_atomic_commit_create_table UUID '00004614-1000-4000-8000-000000000001' (n UInt64)
ENGINE=MergeTree ORDER BY n
SETTINGS disk=disk(name='${OBJECT_STORAGE_DISK}', type=object_storage, object_storage_type=local, metadata_type=local, path='${CLICKHOUSE_DISKS_FILES}/${OBJECT_STORAGE_DISK}_blobs/');
SELECT COUNT() FROM system.tables WHERE database=currentDatabase() AND name='test_database_atomic_commit_create_table';
DROP TABLE test_database_atomic_commit_create_table SYNC;
"
