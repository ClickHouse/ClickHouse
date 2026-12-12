#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `count(c)` over an Iceberg `variant` column, which is read as `Dynamic`, must skip its NULL values
# when it is answered from the manifests with `optimize_trivial_min_max_query`: `Dynamic` is not
# `Nullable`, but it can contain NULL.

TABLE="t_${CLICKHOUSE_DATABASE}_dynamic_count"
TABLE_PATH="${USER_FILES_PATH}/${TABLE}/"
trap 'rm -rf "${TABLE_PATH}" 2>/dev/null' EXIT

CLIENT="${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --optimize_trivial_count_query=1"

${CLIENT} --query "
    CREATE TABLE ${TABLE} (d Dynamic)
    ENGINE = IcebergLocal('${TABLE_PATH}', 'Parquet')
    SETTINGS iceberg_format_version = 3, allow_experimental_iceberg_compaction = 0
"
${CLIENT} --query "INSERT INTO ${TABLE} VALUES (NULL), (3), ('x')"
${CLIENT} --query "INSERT INTO ${TABLE} VALUES (NULL), (NULL)"

for optimize in 1 0; do
    ${CLIENT} --optimize_trivial_min_max_query=${optimize} --query "SELECT count(d), count() FROM ${TABLE}"
done
# Temporary line to make the flaky check run this test.
