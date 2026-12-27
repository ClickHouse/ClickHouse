#!/usr/bin/env bash
# Tags: no-fasttest
# The identity partition values of a `UUID2` column are written into the Iceberg manifests as the 16 canonical bytes,
# the same as for a `UUID` column, although `UUID2` keeps the two halves of the value swapped in memory.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1"

TABLE="t_${CLICKHOUSE_DATABASE}_uuid2_partition"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}" >/dev/null 2>&1
    rm -rf "${TABLE_PATH}"
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE} (u UUID2, v Int64)
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
    PARTITION BY u"

${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} VALUES ('00000000-0000-0000-0000-000000000001', 1), ('61f0c404-5cb3-11e7-907b-a6006ad3dba0', 2)"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} VALUES ('61f0c404-5cb3-11e7-907b-a6006ad3dba0', 3)"

echo "--- UUID2"
${CLICKHOUSE_CLIENT} --query "SELECT u, v FROM ${TABLE} ORDER BY v"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${TABLE} WHERE u = '61f0c404-5cb3-11e7-907b-a6006ad3dba0'"
${CLICKHOUSE_CLIENT} --query "SELECT count() FROM ${TABLE} WHERE u = '00000000-0000-0000-0000-000000000001'"

echo "--- partition values in the manifests"
find "${TABLE_PATH}metadata/" -name '*.avro' ! -name 'snap-*' | while read -r manifest; do
    ${CLICKHOUSE_CLIENT} --query "SELECT hex(data_file.partition.u) FROM file('${manifest}', 'Avro')"
done | sort

echo "--- read as UUID by the table function"
${CLICKHOUSE_CLIENT} --query "
    SELECT toTypeName(u), count() FROM icebergLocal('${TABLE_PATH}')
    WHERE u = '61f0c404-5cb3-11e7-907b-a6006ad3dba0' GROUP BY 1"
