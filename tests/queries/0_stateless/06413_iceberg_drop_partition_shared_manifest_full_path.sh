#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: Iceberg needs Avro for its metadata

# `DROP PARTITION` rewrites a manifest that is shared with another partition and lists the files by full URIs.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

CLICKHOUSE_CLIENT="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --write_full_path_in_iceberg_metadata=1 --iceberg_insert_single_manifest_for_all_partitions=1"

TABLE="t_${CLICKHOUSE_DATABASE}"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
    rm -rf "${TABLE_PATH}"
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --query "
    CREATE TABLE ${TABLE} (p Int32)
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
    PARTITION BY p"

${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} VALUES (1), (2)"
${CLICKHOUSE_CLIENT} --query "ALTER TABLE ${TABLE} DROP PARTITION 1"

${CLICKHOUSE_CLIENT} --query "SELECT p FROM ${TABLE} ORDER BY p"
${CLICKHOUSE_CLIENT} --query "
    SELECT summary['total-data-files'], summary['total-records']
    FROM system.iceberg_history
    WHERE database = currentDatabase() AND table = '${TABLE}' AND operation = 'DELETE'"
