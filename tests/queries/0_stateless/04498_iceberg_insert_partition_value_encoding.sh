#!/usr/bin/env bash
# Tags: no-fasttest
#
# A partition spec field keeps its name when its source column is renamed, and the manifest
# `data_file.partition` record is named by the spec fields, not by their source columns.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}_partition_encoding"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

trap 'rm -rf "${TABLE_PATH}" 2>/dev/null' EXIT

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE} (id Int64, v String)
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
    PARTITION BY icebergBucket(4, id)
"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "INSERT INTO ${TABLE} VALUES (1, 'a')"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "ALTER TABLE ${TABLE} RENAME COLUMN id TO renamed_id"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "INSERT INTO ${TABLE} VALUES (2, 'b')"
${CLICKHOUSE_CLIENT} --query "SELECT renamed_id, v FROM ${TABLE} ORDER BY renamed_id FORMAT TSV"
for manifest in "${TABLE_PATH}metadata/"*.avro; do
    # Skip manifest lists: only manifest files carry the `data_file.partition` record.
    if grep -a -q '"data_file"' "${manifest}"; then
        ${CLICKHOUSE_CLIENT} --query "SELECT DISTINCT 'manifest partition names: ' || arrayStringConcat(tupleNames(data_file.partition), ',') FROM file('${manifest}', Avro) FORMAT TSV"
    fi
done | sort -u
${CLICKHOUSE_CLIENT} --query "DROP TABLE ${TABLE}"
