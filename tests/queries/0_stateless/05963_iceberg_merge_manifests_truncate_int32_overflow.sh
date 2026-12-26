#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# `truncate[10]` of `-2147483648` of an `Int32` column is `-2147483650`, which does not fit the Avro `int` of the
# Iceberg partition type: it is stored as the 32-bit wraparound `2147483646`. The merge of manifests on INSERT rewrites
# the manifests with this value, and the committed snapshot must be readable.
# A manifest of an older ClickHouse version, which recorded the `long` `-2147483650`, is not rewritten: see
# `05982_iceberg_merge_manifests_keeps_unrewritable`.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

T="t_${CLICKHOUSE_DATABASE}_${RANDOM}"
TABLE_PATH="${USER_FILES_PATH}/${T}"

trap 'rm -rf "${TABLE_PATH}"' EXIT

${CLICKHOUSE_CLIENT} --query "CREATE TABLE ${T} (p Int32, v Int32) ENGINE = IcebergLocal('${TABLE_PATH}/', 'Parquet') PARTITION BY icebergTruncate(10, p)"
${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --iceberg_manifest_min_count_to_compact=2 -m --query "
    INSERT INTO ${T} VALUES (-2147483648, 1);
    INSERT INTO ${T} VALUES (-2147483648, 2);
    INSERT INTO ${T} VALUES (-2147483648, 3);"

${CLICKHOUSE_CLIENT} --query "SELECT p, v FROM ${T} ORDER BY v"

${CLICKHOUSE_CLIENT} --query "DROP TABLE ${T}"
