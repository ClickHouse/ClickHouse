#!/usr/bin/env bash
# Tags: no-fasttest, no-random-detach
# Tag no-random-detach: the test expects at most one `IcebergMetadataJSONSchemaRegistrations` per metadata file, but a
#   reattached `IcebergLocal` table has an empty in-memory schema registry, so each query registers the schemas again
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option).

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -euo pipefail

TABLE="t_${CLICKHOUSE_DATABASE}_register_schemas_concurrent_and_alternating"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"

cleanup()
{
    ${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS ${TABLE}"
    rm -rf "${TABLE_PATH}"
}
trap cleanup EXIT
rm -rf "${TABLE_PATH}"

${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${TABLE} (id Int64) ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet') SETTINGS iceberg_use_version_hint = 1"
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
    ${CLICKHOUSE_CLIENT} --iceberg_metadata_staleness_ms 0 --log_comment "${TABLE}_${name}" "$@"
}

echo "-- concurrent"
for i in {1..8}; do
    run "concurrent_${i}" --query "SELECT count() FROM ${TABLE}" > /dev/null &
done
wait

echo "-- alternating"
for name in v2_1 v4_1 v2_2 v4_2; do
    echo "${name:1:1}" > "${TABLE_PATH}metadata/version-hint.text"
    run "${name}" --query "SELECT '${name}', * FROM ${TABLE} ORDER BY id"
done

${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
echo "-- registrations"
${CLICKHOUSE_CLIENT} --query "
    SELECT 'concurrent', sum(ProfileEvents['IcebergMetadataJSONSchemaRegistrations']) <= 1
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND startsWith(log_comment, '${TABLE}_concurrent_')
"
${CLICKHOUSE_CLIENT} --query "
    SELECT substring(log_comment, length('${TABLE}_') + 1) AS name, ProfileEvents['IcebergMetadataJSONSchemaRegistrations']
    FROM system.query_log
    WHERE current_database = currentDatabase() AND type = 'QueryFinish' AND log_comment IN ('${TABLE}_v2_2', '${TABLE}_v4_2')
    ORDER BY name
"
