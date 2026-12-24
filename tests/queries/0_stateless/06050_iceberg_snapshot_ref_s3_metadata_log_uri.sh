#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
# shellcheck source=./iceberg_snapshot_refs.lib
. "$CUR_DIR"/iceberg_snapshot_refs.lib

set -eo pipefail
CH="$CH --write_full_path_in_iceberg_metadata=1 --use_iceberg_metadata_files_cache=1 --iceberg_metadata_staleness_ms=60000"
TABLE="t_iceberg_ref_s3_log_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${CLICKHOUSE_TEST_UNIQUE_NAME}/${CLICKHOUSE_DATABASE}/iceberg_snapshot_ref_s3_metadata_log_uri"

$CH --query "DROP TABLE IF EXISTS ${TABLE}"
$CH --query "CREATE TABLE ${TABLE} (x Int32) ENGINE = IcebergS3(s3_conn, filename = '${TABLE_PATH}')"
$CH --query "INSERT INTO ${TABLE} VALUES (1)"

echo "cached_reads"
$CH --query "SELECT x FROM ${TABLE}"
$CH --query "ALTER TABLE ${TABLE} EXECUTE create_snapshot_ref(name = 'probe')" > /dev/null
$CH --query "SELECT x FROM ${TABLE} SETTINGS iceberg_ref = 'probe'"
$CH --query "ALTER TABLE ${TABLE} EXECUTE drop_snapshot_ref(name = 'probe')" > /dev/null
expect_iceberg_error BAD_ARGUMENTS "Iceberg snapshot reference 'probe' does not exist" \
    "SELECT x FROM ${TABLE} SETTINGS iceberg_ref = 'probe'"

metadata_file="$($CH --format TSVRaw --query "SELECT file FROM system.iceberg_metadata_log_entries WHERE database = currentDatabase() AND table = '${TABLE}' ORDER BY toUInt32(extract(basename(file), '^v?([0-9]+)')) DESC LIMIT 1")"

echo "metadata_log"
$CH --query "SELECT line FROM s3(s3_conn, filename = '${metadata_file}', structure = 'line String', format = 'LineAsString')" \
    | python3 -c '
import json, os, sys
metadata = json.load(sys.stdin)
log = [entry["metadata-file"] for entry in metadata["metadata-log"]]
current = os.path.basename(sys.argv[1])
print(int(len(log) >= 2 and all(path.startswith("s3://") for path in log[-2:])))
print(int([os.path.basename(path) for path in log[-2:]] == ["v3.metadata.json", current] and current == "v4.metadata.json"))
print(int(len(log) == len(set(log))))
' "${metadata_file}"

$CH --query "DROP TABLE ${TABLE}"
