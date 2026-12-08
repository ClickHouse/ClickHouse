#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1"

TABLE="t_${CLICKHOUSE_DATABASE}_uuid_partition"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}" >/dev/null 2>&1
    rm -rf "${TABLE_PATH}"
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE} (u UUID, v Int64)
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
    PARTITION BY u"

${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} VALUES ('00000000-0000-0000-0000-000000000001', 1), ('61f0c404-5cb3-11e7-907b-a6006ad3dba0', 2)"

echo "--- insert"
${CLICKHOUSE_CLIENT} --query "SELECT u, v FROM ${TABLE} ORDER BY v"

${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} VALUES ('61f0c404-5cb3-11e7-907b-a6006ad3dba0', 3)" \
    --iceberg_insert_merge_manifests=1 --iceberg_insert_manifest_min_count_to_merge=2

echo "--- merging insert"
${CLICKHOUSE_CLIENT} --query "SELECT u, v FROM ${TABLE} ORDER BY v"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${TABLE} WHERE u = '61f0c404-5cb3-11e7-907b-a6006ad3dba0'"
