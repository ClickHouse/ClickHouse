#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires encrypted disks.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
workdir=$(mktemp -d "${CLICKHOUSE_TMP}/nested_encrypted.XXXXXX")
trap 'rm -rf -- "$workdir"' EXIT
mkdir "$workdir/blobs"

# After ATTACH the deduplication log must not be reopened for append, even through two encrypted disks.
${CLICKHOUSE_LOCAL} --path "$workdir/db" --query "
    CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x
    SETTINGS disk = disk(type = encrypted, path = 'outer/', key = '1234567812345678',
        disk = disk(type = encrypted, path = 'inner/', key = '8765432187654321', disk = 'base')),
        non_replicated_deduplication_window = 100;
    INSERT INTO t SETTINGS async_insert = 0 VALUES (1);
    DETACH TABLE t SYNC;
    ATTACH TABLE t;
    INSERT INTO t SETTINGS async_insert = 0 VALUES (2);
    -- The first block must still be deduplicated.
    INSERT INTO t SETTINGS async_insert = 0 VALUES (1);
    SELECT x FROM t ORDER BY x;
    DROP TABLE t SYNC;
" -- --custom_local_disks_base_directory="$workdir/" \
    --storage_configuration.disks.base.type=object_storage \
    --storage_configuration.disks.base.object_storage_type=local_blob_storage \
    --storage_configuration.disks.base.metadata_type=plain_rewritable \
    --storage_configuration.disks.base.path="$workdir/blobs/"
