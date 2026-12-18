#!/usr/bin/env bash
# Tags: no-fasttest, no-ordinary-database, no-replicated-database, no-shared-merge-tree
# UNIQUE KEY is refused on a disk that does not support writing with append, also by a full-definition ATTACH.
# no-fasttest: needs the object storage disks and RocksDB.
# no-ordinary-database: an INSERT into a UNIQUE KEY table needs a transaction, which an Ordinary database does not support.
# no-replicated-database: a plain_rewritable disk must not be shared between replicas.
# no-shared-merge-tree: UNIQUE KEY is supported only by plain MergeTree.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

UUID=$($CLICKHOUSE_CLIENT -q "SELECT generateUUIDv4()")

$CLICKHOUSE_CLIENT --enable_unique_key 1 -n -q "
CREATE TABLE t_local (c0 Int32) ENGINE = MergeTree ORDER BY c0 UNIQUE KEY (c0) SETTINGS disk = 'local_plain_rewritable'; -- { serverError SUPPORT_IS_DISABLED }
CREATE TABLE t_enc (c0 Int32) ENGINE = MergeTree ORDER BY c0 UNIQUE KEY (c0) SETTINGS disk = 'encrypted_s3_plain_rewritable_cache'; -- { serverError SUPPORT_IS_DISABLED }
CREATE MATERIALIZED VIEW mv ENGINE = MergeTree ORDER BY c0 UNIQUE KEY (c0) SETTINGS disk = 'local_plain_rewritable' AS SELECT 1::Int32 AS c0; -- { serverError SUPPORT_IS_DISABLED }
CREATE MATERIALIZED VIEW rmv REFRESH EVERY 1 HOUR APPEND ENGINE = MergeTree ORDER BY c0 UNIQUE KEY (c0) SETTINGS disk = 'local_plain_rewritable' EMPTY AS SELECT 1::Int32 AS c0; -- { serverError SUPPORT_IS_DISABLED }

CREATE TABLE t_s3 (c0 Int32) ENGINE = MergeTree ORDER BY c0 UNIQUE KEY (c0) SETTINGS disk = 's3_disk';
INSERT INTO t_s3 VALUES (1), (2);
INSERT INTO t_s3 VALUES (2);
SELECT count() FROM t_s3;
DROP TABLE t_s3;
"

# The full-definition ATTACH runs in clickhouse-local, on a local plain_rewritable disk of its own.
work_dir="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
rm -rf "${work_dir}"
mkdir -p "${work_dir}"
$CLICKHOUSE_LOCAL --enable_unique_key 1 --path "${work_dir}/db" -n -q "
CREATE DATABASE d ENGINE = Atomic;
ATTACH TABLE d.t_attached UUID '$UUID' (c0 Int32) ENGINE = MergeTree ORDER BY c0 UNIQUE KEY (c0) SETTINGS disk = disk(type = object_storage, object_storage_type = local, metadata_type = plain_rewritable, path = '${work_dir}/disk/'); -- { serverError SUPPORT_IS_DISABLED }
" -- --custom_local_disks_base_directory="${work_dir}/"
rm -rf "${work_dir}"
