#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# `OPTIMIZE TABLE` must compact an Iceberg table whose metadata files are gzip-compressed.
# https://github.com/ClickHouse/ClickHouse/issues/124869

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

${CLICKHOUSE_CLIENT} --iceberg_metadata_compression_method=gzip --query "
    CREATE TABLE ${TABLE} (id Int64)
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
    SETTINGS iceberg_format_version = 2,
             allow_experimental_iceberg_compaction = 1,
             iceberg_compaction_delay_bias = 86400
"

${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query \
    "INSERT INTO ${TABLE} VALUES (1), (2), (3)"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --mutations_sync=2 --query \
    "ALTER TABLE ${TABLE} DELETE WHERE id = 1"

${CLICKHOUSE_CLIENT} --query "SELECT arraySort(groupArray(id)) FROM ${TABLE}"
test -f "${TABLE_PATH}metadata/v3.gz.metadata.json"; echo $?

${CLICKHOUSE_CLIENT} --allow_experimental_iceberg_compaction=1 --query "OPTIMIZE TABLE ${TABLE}"

# Cloud can return from `OPTIMIZE TABLE` before the compaction is visible.
for ((attempt = 0; attempt < 30; ++attempt)); do
    if test -f "${TABLE_PATH}metadata/v4.gz.metadata.json"; then
        break
    fi
    sleep 1
done

test -f "${TABLE_PATH}metadata/v4.gz.metadata.json"; echo $?
${CLICKHOUSE_CLIENT} --query "
    SELECT JSONExtractString(snapshot, 'summary', 'total-delete-files')
    FROM file('${TABLE_PATH}metadata/v4.gz.metadata.json', JSONAsString, 'json String', 'gzip')
    ARRAY JOIN JSONExtractArrayRaw(json, 'snapshots') AS snapshot
    WHERE JSONExtractInt(snapshot, 'snapshot-id') = JSONExtractInt(json, 'current-snapshot-id')
"
${CLICKHOUSE_CLIENT} --query "SELECT arraySort(groupArray(id)) FROM ${TABLE}"
# A fresh reader decompresses the new metadata file from storage.
${CLICKHOUSE_CLIENT} --query "
    SELECT arraySort(groupArray(id)) FROM icebergLocal('${TABLE_PATH}')
    SETTINGS use_iceberg_metadata_files_cache = 0
"

${CLICKHOUSE_CLIENT} --query "DROP TABLE ${TABLE} SYNC"
rm -rf "${TABLE_PATH}" 2>/dev/null
