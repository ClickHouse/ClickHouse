#!/usr/bin/env bash
# Tags: no-fasttest, no-parallel, no-random-detach
# Tag no-random-detach: `cached_2` and `dropped_2` must not register the schemas of `metadata.json` again, but the
#   reattached table has a new schema processor, so `IcebergMetadataJSONSchemaRegistrations` is counted in every
#   `SELECT`
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option).
# - no-parallel: `SYSTEM DROP ICEBERG METADATA CACHE` is used.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

TABLE="t_${CLICKHOUSE_DATABASE}_register_schemas_after_cache_drop"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
    rm -rf "${TABLE_PATH}"
}
trap cleanup EXIT
rm -rf "${TABLE_PATH}"

${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${TABLE} (id Int64) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')"
${CLICKHOUSE_CLIENT} --multiquery --query "
    SET allow_insert_into_iceberg = 1;
    INSERT INTO ${TABLE} VALUES (1);
    ALTER TABLE ${TABLE} ADD COLUMN a Nullable(Int64);
    INSERT INTO ${TABLE} VALUES (2, 20);
"

run()
{
    local name=$1
    shift
    echo "-- ${name}"
    ${CLICKHOUSE_CLIENT} --log_comment "${TABLE}_${name}" "$@"
}

run cached_1 --query "SELECT * FROM ${TABLE} ORDER BY id"
run cached_2 --query "SELECT * FROM ${TABLE} ORDER BY id"
${CLICKHOUSE_CLIENT} --query "SYSTEM DROP ICEBERG METADATA CACHE"
run dropped_1 --query "SELECT * FROM ${TABLE} ORDER BY id"
run dropped_2 --query "SELECT * FROM ${TABLE} ORDER BY id"

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
echo "-- profile events"
${CLICKHOUSE_CLIENT} --query "
    SELECT
        substring(log_comment, length('${TABLE}_') + 1) AS name,
        ProfileEvents['IcebergMetadataJSONSchemaRegistrations'] > 0 AS registered
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, '${TABLE}_')
    ORDER BY event_time_microseconds
"
