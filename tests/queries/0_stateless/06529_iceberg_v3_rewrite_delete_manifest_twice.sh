#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: needs Iceberg writes.

# A DELETE of a format-version 3 Iceberg table replaces the deletion vectors of the data files it touches and
# rewrites every delete manifest that holds a replaced vector. Here the same manifest is rewritten twice: the
# second rewrite must drop the entry that the first one marked DELETED, must keep the entries whose data file it
# does not touch as EXISTING, and must keep their data sequence number as the `min_sequence_number` of the manifest.
# Iceberg table spec v3, "Manifests" and "Manifest Lists": entry `status` is 0 = EXISTING, 1 = ADDED, 2 = DELETED,
# "deleted entries are required only in the snapshot that deleted the file"; `min_sequence_number` is "the minimum
# data sequence number of all live data or delete files in the manifest".

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

LAKE_RELATIVE="lakehouses/${CLICKHOUSE_DATABASE}_rewrite_delete_manifest_twice"
LAKE="${CLICKHOUSE_USER_FILES}/${LAKE_RELATIVE}"
rm -rf "${LAKE}"
mkdir -p "${LAKE}"

SETTINGS="--allow_insert_into_iceberg=1 --max_insert_threads=1 --max_threads=1"

# The delete manifests of the current snapshot: the counters of their manifest list entries, then their entries.
show_delete_manifests()
{
    local manifest_list
    manifest_list=$(python3 - "${LAKE}/t/metadata" <<'PY'
import glob, json, os, re, sys
path = max(glob.glob(os.path.join(sys.argv[1], "v*.metadata.json")),
           key=lambda name: int(re.search(r"/v(\d+)\.metadata\.json$", name).group(1)))
with open(path) as f:
    metadata = json.load(f)
snapshot = next(s for s in metadata["snapshots"] if s["snapshot-id"] == metadata["current-snapshot-id"])
keys = ["operation", "added-delete-files", "removed-delete-files", "added-position-deletes",
        "removed-position-deletes", "total-delete-files", "total-position-deletes"]
print(" ".join(f"{key}={snapshot['summary'].get(key, '-')}" for key in keys), file=sys.stderr)
print(snapshot["manifest-list"].rsplit("/", 1)[-1])
PY
)
    local list_file="${LAKE_RELATIVE}/t/metadata/${manifest_list}"
    ${CLICKHOUSE_CLIENT} --query "
        SELECT 'manifest', added_files_count, existing_files_count, deleted_files_count,
            added_rows_count, existing_rows_count, deleted_rows_count, min_sequence_number
        FROM file('${list_file}', 'Avro') WHERE content = 1
        ORDER BY added_files_count, existing_files_count, deleted_files_count,
            added_rows_count, existing_rows_count, deleted_rows_count, min_sequence_number"
    local manifests
    manifests=$(${CLICKHOUSE_CLIENT} --query "
        SELECT replaceRegexpOne(manifest_path, '.*/', '') FROM file('${list_file}', 'Avro') WHERE content = 1" | paste -sd,)
    ${CLICKHOUSE_CLIENT} --query "
        SELECT 'entry', ['EXISTING', 'ADDED', 'DELETED'][status + 1] AS state, count(), sum(data_file.record_count)
        FROM file('${LAKE_RELATIVE}/t/metadata/{${manifests}}', 'Avro') GROUP BY state ORDER BY state"
}

echo "-- one deletion vector per data file, all added by one snapshot"
${CLICKHOUSE_CLIENT} ${SETTINGS} --query "
    CREATE TABLE t (k Int32) ENGINE = IcebergLocal('${LAKE}/t') SETTINGS iceberg_format_version = 3;
    INSERT INTO t SELECT number FROM numbers(10);
    INSERT INTO t SELECT 100 + number FROM numbers(10);
    INSERT INTO t SELECT 200 + number FROM numbers(10);
    DELETE FROM t WHERE k IN (0, 1, 100, 200, 201);"
show_delete_manifests 2>&1

echo "-- first rewrite: the replaced vector becomes DELETED, the two others EXISTING"
${CLICKHOUSE_CLIENT} ${SETTINGS} --query "DELETE FROM t WHERE k = 2;"
show_delete_manifests 2>&1

echo "-- second rewrite of the same manifest: its DELETED entry is gone, the untouched entry stays EXISTING"
${CLICKHOUSE_CLIENT} ${SETTINGS} --query "DELETE FROM t WHERE k = 101;"
show_delete_manifests 2>&1

echo "-- the surviving rows"
${CLICKHOUSE_CLIENT} --query "SELECT count(), groupArray(k) FROM (SELECT k FROM icebergLocal('${LAKE}/t') ORDER BY k)"

${CLICKHOUSE_CLIENT} --query "DROP TABLE t"
rm -rf "${LAKE}"
