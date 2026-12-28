#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the Iceberg engine and its Avro metadata are not in the fast test
#
# How an Iceberg table picks its metadata file, see the setting descriptions in
# src/Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h:
#  * `iceberg_use_version_hint` ("Get latest metadata path from version-hint.text file"): the file is
#    a hint, so a hint that names a version for which no metadata file exists must not fail the read;
#    the reader falls back to listing the metadata directory.
#  * `iceberg_metadata_table_uuid` ("Explicit table UUID to read metadata for"): a UUID that is equal
#    to the `table-uuid` of the table's own metadata is accepted, also by the metadata lookups that
#    follow the one of CREATE TABLE.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
M="${TABLE_PATH}metadata"

function cleanup()
{
    rm -rf "${TABLE_PATH}" 2>/dev/null
}
trap cleanup EXIT

# `--send_logs_level=error`: the fallback below is reported as a warning.
CLIENT="${CLICKHOUSE_CLIENT} --send_logs_level=error --iceberg_metadata_staleness_ms=0 --allow_insert_into_iceberg=1"

${CLIENT} --query "CREATE TABLE ${TABLE} (c0 Int64) ENGINE = IcebergLocal('${TABLE_PATH}')"
${CLIENT} --query "INSERT INTO ${TABLE} VALUES (1)"
${CLIENT} --query "INSERT INTO ${TABLE} VALUES (2)"

# A hint that names version 999, for which no metadata file exists: the read falls back to listing
# and finds v3.metadata.json, the state after both inserts.
echo -n '999' > "${M}/version-hint.text"
echo "unresolvable hint, sum: $(${CLIENT} --query "SELECT sum(c0) FROM icebergLocal('${TABLE_PATH}', SETTINGS iceberg_use_version_hint = 1)")"
rm "${M}/version-hint.text"

# A second table over the same path, reading it under the UUID of its own metadata. The lookup of
# CREATE TABLE knows no UUID of the table yet, every later lookup compares the two.
UUID=$(python3 -c 'import json, sys; print(json.load(open(sys.argv[1]))["table-uuid"])' "${M}/v3.metadata.json")
${CLIENT} --query "CREATE TABLE IF NOT EXISTS ${TABLE}_uuid (c0 Int64) ENGINE = IcebergLocal('${TABLE_PATH}') SETTINGS iceberg_metadata_table_uuid = '${UUID}'"
echo "matching uuid, sum: $(${CLIENT} --query "SELECT sum(c0) FROM ${TABLE}_uuid")"
echo "matching uuid, rows: $(${CLIENT} --query "SELECT count() FROM ${TABLE}_uuid")"

${CLIENT} --query "DROP TABLE ${TABLE}_uuid"
${CLIENT} --query "DROP TABLE ${TABLE}"
