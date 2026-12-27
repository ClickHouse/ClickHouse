#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build has no Parquet support

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A repeated group is never NULL: the element of a legacy two-level list and the `key_value` of a map read as a `Nullable(Tuple)`.
TWO_LEVEL_FILE="${CUR_DIR}/data_parquet/05872_parquet_two_level_list_single_field.parquet"
MAP_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"
STRUCTURE="id Int32, arr Array(Nullable(Tuple(a Nullable(Int32)))), tup Array(Nullable(Tuple(a Nullable(Int32))))"

${CLICKHOUSE_LOCAL} --query "
    SELECT id, arr, arrayMap(x -> x IS NULL, arr), tup, arrayMap(x -> x IS NULL, tup) FROM file('${TWO_LEVEL_FILE}', Parquet, '${STRUCTURE}') ORDER BY id;
    SELECT id, arr, tup FROM file('${TWO_LEVEL_FILE}', Parquet, '${STRUCTURE}') ORDER BY id SETTINGS input_format_null_as_default = 0;
    SELECT map('a', 1::UInt8) AS m INTO OUTFILE '${MAP_FILE}' TRUNCATE FORMAT Parquet;
    SELECT m, arrayMap(x -> x IS NULL, m) FROM file('${MAP_FILE}', Parquet, 'm Array(Nullable(Tuple(key String, value UInt8)))');"

rm -f "${MAP_FILE}"
