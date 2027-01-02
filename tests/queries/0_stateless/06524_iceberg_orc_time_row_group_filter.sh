#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: requires `IcebergLocal` (USE_AVRO build option)
#
# An Iceberg `time` column in an ORC data file is read as `Time64(6)`. A predicate with a function
# on another column enables the ORC row group filter, which must compare the `time` column with
# `Time64(6)` bounds rather than with the raw microseconds and must not skip the matching row group.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

table="t_${CLICKHOUSE_DATABASE}_${RANDOM}_orc_time"
path="${USER_FILES_PATH}/${table}/"
trap 'rm -rf "${USER_FILES_PATH:?}/${table:?}" 2>/dev/null' EXIT

${CLICKHOUSE_CLIENT} --allow_insert_into_iceberg=1 --query "
    CREATE TABLE ${table} (t Time64(6), x Int64) ENGINE = IcebergLocal('${path}', 'ORC');
    INSERT INTO ${table} VALUES ('12:34:56.123456', 0);"

for push_down in 0 1; do
    ${CLICKHOUSE_CLIENT} --query "
        SELECT count() FROM ${table} WHERE t = '12:34:56.123456' AND x + 1 > 0
        SETTINGS input_format_orc_filter_push_down = ${push_down};
        SELECT count() FROM ${table} WHERE t > '12:00:00' AND t < '13:00:00' AND x + 1 > 0
        SETTINGS input_format_orc_filter_push_down = ${push_down};
        SELECT count() FROM ${table} WHERE t > '13:00:00' AND x + 1 > 0
        SETTINGS input_format_orc_filter_push_down = ${push_down};
        SELECT count() FROM file('${path}data/*.orc') WHERE t = '12:34:56.123456' AND x + 1 > 0
        SETTINGS input_format_orc_filter_push_down = ${push_down};"
done

${CLICKHOUSE_CLIENT} --query "DROP TABLE ${table}"
