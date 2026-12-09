#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CH="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --allow_experimental_iceberg_snapshot_refs=1 --use_iceberg_metadata_files_cache=0 --write_full_path_in_iceberg_metadata=1"
TABLE="t_iceberg_ref_s3_log_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${CLICKHOUSE_TEST_UNIQUE_NAME}/${CLICKHOUSE_DATABASE}/iceberg_snapshot_ref_s3_metadata_log_uri"

$CH --query "DROP TABLE IF EXISTS ${TABLE}"
$CH --query "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergS3(s3_conn, filename = '${TABLE_PATH}')"
$CH --query "INSERT INTO ${TABLE} VALUES (1)"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'probe')" > /dev/null
$CH --query "ALTER TABLE ${TABLE} EXECUTE drop_snapshot_ref(name = 'probe')" > /dev/null

metadata_file="$($CH --format TSVRaw --query "SELECT file FROM system.iceberg_metadata_log_entries WHERE database = currentDatabase() AND table = '${TABLE}' ORDER BY toUInt32(extract(basename(file), '^v?([0-9]+)')) DESC LIMIT 1")"

# The last log entry must be the metadata file just written, and the log must not repeat a path.
# A prefix check alone still passes when the log records the previous file twice and omits this one.
echo "metadata_log"
$CH --query "SELECT line FROM s3(s3_conn, filename = '${metadata_file}', structure = 'line String', format = 'LineAsString')" \
    | python3 -c '
import json, os, sys
metadata = json.load(sys.stdin)
log = [entry["metadata-file"] for entry in metadata["metadata-log"]]
current = os.path.basename(sys.argv[1])
print(int(bool(log) and log[-1].startswith("s3://")))
print(int(bool(log) and os.path.basename(log[-1]) == current))
print(int(len(log) == len(set(log))))
' "${metadata_file}"

$CH --query "DROP TABLE ${TABLE}"
