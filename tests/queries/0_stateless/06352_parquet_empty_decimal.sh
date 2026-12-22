#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: Parquet support is not built in fast-test images

# https://github.com/ClickHouse/ClickHouse/issues/143714
# A zero-width Parquet Decimal (an empty `BYTE_ARRAY` value or statistic, or `FIXED_LEN_BYTE_ARRAY` of length 0) is rejected.
# The `BYTE_ARRAY` Decimal(9, 0) files hold '', 5, -1 and 5, 7 with empty min/max statistics.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_LOCAL -q "SELECT d FROM file('$CUR_DIR/data_parquet/06352_empty_byte_array_decimal.parquet')" 2>&1 | grep -o -m1 'CANNOT_PARSE_NUMBER'
$CLICKHOUSE_LOCAL -q "SELECT d FROM file('$CUR_DIR/data_parquet/06352_empty_byte_array_decimal_stats.parquet') WHERE d > 6 SETTINGS input_format_parquet_filter_push_down = 0"
$CLICKHOUSE_LOCAL -q "SELECT d FROM file('$CUR_DIR/data_parquet/06352_empty_byte_array_decimal_stats.parquet') WHERE d > 6 SETTINGS input_format_parquet_filter_push_down = 1" 2>&1 | grep -o -m1 'CANNOT_PARSE_NUMBER'
$CLICKHOUSE_LOCAL -q "SELECT d FROM file('$CUR_DIR/data_parquet/06352_zero_width_fixed_decimal.parquet')" 2>&1 | grep -o -m1 'INCORRECT_DATA'
