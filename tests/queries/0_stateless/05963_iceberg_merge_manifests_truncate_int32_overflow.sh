#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)

# `icebergTruncate(10, p)` of an `Int32` column returns an `Int64`: the partition value of `-2147483648` is
# `-2147483650`, which does not fit the Avro `int` of the Iceberg partition type. The merge of manifests on INSERT
# must not rewrite such a manifest, otherwise the committed snapshot cannot be read.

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
