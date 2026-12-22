#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database, no-shared-merge-tree
# Tag no-fasttest: creates a custom object-storage disk
# Tag no-replicated-database: plain rewritable should not be shared between replicas
# Tag no-shared-merge-tree: SharedMergeTree does not write the blobs of the table to the disk of the `disk` setting

# A `plain_rewritable` disk removes blobs without knowing their size. `system.blob_storage_log` must record
# `data_size = 0` for such `Delete` events instead of `StoredObject::UnknownSize` (2^64 - 1).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

disk_name="${CLICKHOUSE_TEST_UNIQUE_NAME}"

$CLICKHOUSE_CLIENT -m -q "
    DROP TABLE IF EXISTS t_blob_log_unknown_size SYNC;

    CREATE TABLE t_blob_log_unknown_size (a UInt64, s String) ENGINE = MergeTree ORDER BY a
    SETTINGS disk = disk(
        name = '${disk_name}',
        type = 'object_storage',
        object_storage_type = 'local_blob_storage',
        metadata_type = 'plain_rewritable',
        path = '${CLICKHOUSE_DISKS_FILES%/}/${disk_name}/');

    INSERT INTO t_blob_log_unknown_size SELECT number, toString(number) FROM numbers(100);

    DROP TABLE t_blob_log_unknown_size SYNC;

    SYSTEM FLUSH LOGS blob_storage_log;

    SELECT count() > 0, countIf(data_size = 18446744073709551615)
    FROM system.blob_storage_log
    WHERE event_date >= yesterday() AND event_type = 'Delete' AND disk_name = '${disk_name}';
"
