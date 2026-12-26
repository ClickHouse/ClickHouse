#!/usr/bin/env bash
# `RowBinary` writes number columns with the default serialization as their raw bytes, and the other columns through their serialization.

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

STRUCTURE="u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64, u128 UInt128, u256 UInt256, i8 Int8, i16 Int16, i32 Int32, i64 Int64, i128 Int128, i256 Int256, f32 Float32, f64 Float64, b Bool, d Date, e Enum8('a' = 1, 'b' = 2), n Nullable(Int32), s String, lc LowCardinality(String)"

QUERY="SELECT
    toUInt8(number), toUInt16(number * 7), toUInt32(number * 1001), toUInt64(number * 1000003), bitShiftLeft(toUInt128(number), 100) + 1, bitShiftLeft(toUInt256(number), 200) + 3,
    toInt8(number - 50), toInt16(number * -7), toInt32(number * -1001), toInt64(number * -1000003), -bitShiftLeft(toInt128(number), 100) - 5, -bitShiftLeft(toInt256(number), 200) - 7,
    toFloat32(number / 3), toFloat64(number / 7), toBool(number % 2), toDate('2020-01-01') + number, CAST(if(number % 2 = 0, 'a', 'b'), 'Enum8(\\'a\\' = 1, \\'b\\' = 2)'), if(number % 3 = 0, NULL, toInt32(number)), toString(number), toLowCardinality(toString(number % 5))
FROM numbers(100)"

${CLICKHOUSE_CLIENT} -q "$QUERY FORMAT RowBinary" | md5sum
${CLICKHOUSE_CLIENT} -q "$QUERY FORMAT RowBinaryWithNamesAndTypes" | md5sum
${CLICKHOUSE_CLIENT} -q "$QUERY FORMAT RowBinary SETTINGS max_block_size = 7" | ${CLICKHOUSE_LOCAL} --input-format RowBinary --structure "$STRUCTURE" -q "SELECT count(), sum(u64), sum(i128), sum(u256), sum(f64), countIf(b), sum(n), max(s) FROM table"

# A sparse column is written through its serialization.
${CLICKHOUSE_CLIENT} -q "DROP TABLE IF EXISTS t_row_binary_sparse"
${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_row_binary_sparse (k UInt64, v UInt64) ENGINE = MergeTree ORDER BY k SETTINGS ratio_of_defaults_for_sparse_serialization = 0.5"
${CLICKHOUSE_CLIENT} -q "INSERT INTO t_row_binary_sparse SELECT number, if(number % 10 = 0, number, 0) FROM numbers(1000)"
${CLICKHOUSE_CLIENT} -q "SELECT k, v FROM t_row_binary_sparse ORDER BY k FORMAT RowBinary SETTINGS allow_special_serialization_kinds_in_output_formats = 1" | ${CLICKHOUSE_LOCAL} --input-format RowBinary --structure 'k UInt64, v UInt64' -q "SELECT count(), sum(k), sum(v), countIf(v != 0) FROM table"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_row_binary_sparse"
