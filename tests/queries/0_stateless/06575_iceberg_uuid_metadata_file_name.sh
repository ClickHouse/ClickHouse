#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg (Avro) is not in fast test

# https://github.com/ClickHouse/ClickHouse/issues/139120
# A metadata file named `<uuid>.metadata.json` is read when an explicit pointer names it
# (`iceberg_metadata_file_path`, the version hint); only the directory listing skips such names
# as files a commit in progress left behind.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
M="${TABLE_PATH}metadata"

function cleanup()
{
    rm -rf "${TABLE_PATH}" 2>/dev/null
}
trap cleanup EXIT

CLIENT="${CLICKHOUSE_CLIENT} --iceberg_metadata_staleness_ms=0 --allow_insert_into_iceberg=1"

function query_with()
{
    ${CLIENT} --query "SELECT sum(c0) FROM icebergLocal('${TABLE_PATH}'${1:+, SETTINGS $1})" 2>&1
}

# The sum, or the name of the error.
function sum_with()
{
    query_with "$1" | grep -oE '^[0-9]+$|\((FILE_DOESNT_EXIST|ICEBERG_SPECIFICATION_VIOLATION)\)$' | head -1
}

# v1 is the empty table, v2 holds the rows 1, 2, 3.
${CLIENT} --query "CREATE TABLE ${TABLE} (c0 Int64) ENGINE = IcebergLocal('${TABLE_PATH}')"
${CLIENT} --query "INSERT INTO ${TABLE} VALUES (1), (2), (3)"

UUID=aabbccdd-aabb-4aab-aabb-aabbccddeeff
DIGITS_UUID=12345678-aabb-4aab-aabb-aabbccddeeff
cp "${M}/v2.metadata.json" "${M}/${UUID}.metadata.json"
cp "${M}/v2.metadata.json" "${M}/${DIGITS_UUID}.metadata.json"
gzip -c "${M}/v2.metadata.json" > "${M}/${UUID}.gz.metadata.json"
cp "${M}/v2.metadata.json" "${M}/nodot"

echo "explicit uuid: $(sum_with "iceberg_metadata_file_path = 'metadata/${UUID}.metadata.json'")"
echo "explicit uuid with digits: $(sum_with "iceberg_metadata_file_path = 'metadata/${DIGITS_UUID}.metadata.json'")"
echo "explicit compressed uuid: $(sum_with "iceberg_metadata_file_path = 'metadata/${UUID}.gz.metadata.json'")"
echo "explicit name without a dot: $(sum_with "iceberg_metadata_file_path = 'metadata/nodot'")"

echo -n "${UUID}.metadata.json" > "${M}/version-hint.text"
echo "version hint with the uuid file name: $(sum_with "iceberg_use_version_hint = 1")"
echo -n "${UUID}" > "${M}/version-hint.text"
echo "version hint with the bare uuid: $(sum_with "iceberg_use_version_hint = 1")"
rm "${M}/version-hint.text"

# The listing still skips uuid names: with v2 gone, it reads v1 (empty) and not a newer uuid copy of v2.
rm "${M}/v2.metadata.json"
echo "listing by version: $(sum_with)"
echo "listing by last-updated-ms: $(sum_with "iceberg_recent_metadata_file_by_last_updated_ms_field = 1")"

echo "explicit missing file: $(sum_with "iceberg_metadata_file_path = 'metadata/missing.metadata.json'")"

rm "${M}/v1.metadata.json"
echo "only uuid names, listing: $(sum_with)"
query_with | grep -qE "3 candidates found under .*, 3 of them temporary commit files" && echo "only uuid names, listing: all 3 reported as temporary"

${CLIENT} --query "DROP TABLE ${TABLE}"
