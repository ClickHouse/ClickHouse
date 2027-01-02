#!/usr/bin/env bash
# Tags: no-fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

TABLE="t_${CLICKHOUSE_DATABASE}_${RANDOM}_mutation_after_time_travel"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
    rm -rf "${TABLE_PATH}"
}
trap cleanup EXIT

${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${TABLE} (i Int32, s String) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} SETTINGS allow_insert_into_iceberg = 1 VALUES (1, 'a'), (2, 'b')"
${CLICKHOUSE_CLIENT} --query "ALTER TABLE ${TABLE} RENAME COLUMN s TO s2 SETTINGS allow_insert_into_iceberg = 1"
${CLICKHOUSE_CLIENT} --query "INSERT INTO ${TABLE} SETTINGS allow_insert_into_iceberg = 1 VALUES (3, 'a')"

SNAPSHOT=$(${CLICKHOUSE_CLIENT} --query "SELECT snapshot_id FROM system.iceberg_history WHERE database = currentDatabase() AND table = '${TABLE}' ORDER BY made_current_at LIMIT 1")
${CLICKHOUSE_CLIENT} --query "SELECT * FROM ${TABLE} ORDER BY i SETTINGS iceberg_snapshot_id = ${SNAPSHOT}"

${CLICKHOUSE_CLIENT} --query "ALTER TABLE ${TABLE} DELETE WHERE s2 = 'a' SETTINGS allow_insert_into_iceberg = 1"
${CLICKHOUSE_CLIENT} --query "SELECT * FROM ${TABLE} ORDER BY i"
