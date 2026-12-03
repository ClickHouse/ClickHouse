#!/usr/bin/env bash
# Tags: no-fasttest, no-replicated-database
# Tag no-fasttest: Iceberg needs Avro and Parquet, which the fasttest build lacks.
# Tag no-replicated-database: the replica of the other shard applies the `ALTER` again to the same table directory.

# https://github.com/ClickHouse/ClickHouse/issues/135664
# Each table has one file of `(k long, x int)` rows (2, -2147483648), (1, 0), sorted by `k` and tagged with sort order 1,
# then `x` is promoted to `long` and sort order 1 set to `truncate[10](x)`, so the file is in Iceberg's 32-bit `truncate`
# order of `x`, while its schema is resolved as `long`.
# Fixture `iceberg_read_in_order_rewritten_manifest`: written by ClickHouse, then its manifest was rewritten under the
# promoted schema with the entry kept EXISTING with its snapshot, as Iceberg's `rewrite_manifests` does, and that snapshot
# expired. `t_cleaned`: the same, with the expiry also removing the schema no retained snapshot uses (`cleanExpiredMetadata`).
# `retried`: its snapshot records the promoted schema, as a commit retried after a concurrent promotion does, and its
# manifest the schema of the file; the `int` schema is removed from the metadata.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LAKE="${CLICKHOUSE_USER_FILES_UNIQUE}"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"
cp -r "${CUR_DIR}/data_minio/iceberg_read_in_order_rewritten_manifest/t" "${LAKE}/t"
cp -r "${LAKE}/t" "${LAKE}/t_cleaned"
cp -r "${LAKE}/t" "${LAKE}/t_by_k"

${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "
    CREATE TABLE retried_writer (k Int64, x Int32) ENGINE = IcebergLocal('${LAKE}/retried/', 'Parquet') ORDER BY k;
    INSERT INTO retried_writer SETTINGS max_threads = 1, max_insert_threads = 1 VALUES (2, -2147483648), (1, 0);
    ALTER TABLE retried_writer MODIFY COLUMN x Nullable(Int64);
    DROP TABLE retried_writer;"

python3 - "${LAKE}" <<'PY'
import json
import sys

lake = sys.argv[1]

def patch(source, target, edit):
    with open(source) as f:
        metadata = json.load(f)
    edit(metadata)
    with open(target, "w") as f:
        json.dump(metadata, f, indent=4)

def set_sort_field(metadata, source_id, transform):
    for order in metadata["sort-orders"]:
        if order["order-id"] == metadata["default-sort-order-id"]:
            order["fields"][0].update({"source-id": source_id, "transform": transform})

def clean(metadata):
    metadata["schemas"] = [s for s in metadata["schemas"] if s["schema-id"] == metadata["current-schema-id"]]

def retry(metadata):
    set_sort_field(metadata, 2, "truncate[10]")
    for snapshot in metadata["snapshots"]:
        snapshot["schema-id"] = metadata["current-schema-id"]
    clean(metadata)

patch(f"{lake}/t_cleaned/metadata/v4.metadata.json", f"{lake}/t_cleaned/metadata/v4.metadata.json", clean)
patch(f"{lake}/t_by_k/metadata/v4.metadata.json", f"{lake}/t_by_k/metadata/v4.metadata.json", lambda m: set_sort_field(m, 1, "identity"))
patch(f"{lake}/retried/metadata/v3.metadata.json", f"{lake}/retried/metadata/v4.metadata.json", retry)
PY

SETTINGS="max_threads = 1, optimize_sorting_by_input_stream_properties = 1, enable_parallel_replicas = 0, use_iceberg_metadata_files_cache = 0"

for table in t t_cleaned retried; do
    ${CLICKHOUSE_CLIENT} --query "
        CREATE TABLE ${table} ENGINE = IcebergLocal('${LAKE}/${table}/');
        SELECT '${table}', JSONLength(raw, 'schemas') FROM file('${LAKE}/${table}/metadata/v4.metadata.json', RawBLOB, 'raw String');
        SELECT schema_id, sort_order_id FROM system.iceberg_files WHERE database = currentDatabase() AND table = '${table}' AND content = 'DATA'
        SETTINGS use_iceberg_metadata_files_cache = 0;
        SELECT groupArray(x) FROM (SELECT x FROM ${table} ORDER BY icebergTruncate(10, x)) SETTINGS ${SETTINGS}, optimize_read_in_order = 1;
        SELECT groupArray(x) FROM (SELECT x FROM ${table} ORDER BY icebergTruncate(10, x)) SETTINGS ${SETTINGS}, optimize_read_in_order = 0;
        DROP TABLE ${table};"
done

# Sorted by `k`, whose order does not depend on the schema the file was written with: read in order.
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE t_by_k ENGINE = IcebergLocal('${LAKE}/t_by_k/');
    SELECT 't_by_k', countIf(explain ILIKE '%PartialSortingTransform%') FROM (EXPLAIN PIPELINE SELECT k FROM t_by_k ORDER BY k) SETTINGS ${SETTINGS}, optimize_read_in_order = 1;
    SELECT groupArray(k) FROM (SELECT k FROM t_by_k ORDER BY k) SETTINGS ${SETTINGS}, optimize_read_in_order = 1;
    DROP TABLE t_by_k;"

rm -rf "${LAKE}"
