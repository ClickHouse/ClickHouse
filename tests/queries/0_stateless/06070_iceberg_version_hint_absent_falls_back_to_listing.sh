#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: requires `IcebergLocal` (USE_AVRO).

# A commit takes back the `version-hint.text` it has created when the object storage reports no
# `ETag` for it, and a writer without `iceberg_use_version_hint` never creates one. A reader and a
# writer with `iceberg_use_version_hint = 1` then resolve the table by listing instead of failing
# on the absent hint.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE} (c0 Int32)
    ENGINE = IcebergLocal('${TABLE_PATH}')
    SETTINGS iceberg_use_version_hint = 1
"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "INSERT INTO ${TABLE} VALUES (1)"

# The state a take-back leaves behind: the published metadata files without the hint.
rm "${TABLE_PATH}metadata/version-hint.text"

echo "fresh read:"
${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache=0 --query "SELECT c0 FROM ${TABLE} ORDER BY c0"

${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --use_iceberg_metadata_files_cache=0 --query "INSERT INTO ${TABLE} VALUES (2)"

echo "read after the next write:"
${CLICKHOUSE_CLIENT} --use_iceberg_metadata_files_cache=0 --query "SELECT c0 FROM ${TABLE} ORDER BY c0"

echo "read by listing:"
${CLICKHOUSE_CLIENT} --query "SELECT c0 FROM icebergLocal('${TABLE_PATH}', 'Parquet') ORDER BY c0"

${CLICKHOUSE_CLIENT} --query "DROP TABLE ${TABLE}"
rm -rf "${TABLE_PATH}"
