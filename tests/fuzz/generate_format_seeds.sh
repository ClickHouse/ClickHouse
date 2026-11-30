#!/bin/bash

set -euo pipefail

# Writes the seed corpus of `vortex_format_fuzzer` with a ClickHouse binary. libFuzzer does not get to a valid
# Vortex file from random bytes because Rust code without coverage parses the footer, so it starts from files
# that ClickHouse writes. A seed is the table structure on the first line and then the file. The structure has
# to use the column names of the file, otherwise the reader returns default values and decodes nothing.

SCRIPT_DIR=$(dirname "$(realpath "$0")")
CLICKHOUSE_BIN="${CLICKHOUSE_BIN:-$SCRIPT_DIR/../../build/programs/clickhouse}"
OUTPUT_DIR="${OUTPUT_DIR:-$SCRIPT_DIR}"
SEEDS_DIR="$OUTPUT_DIR/vortex_format_fuzzer.in"

TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT
# Recreated, so that removed seeds do not stay behind.
rm -rf "$SEEDS_DIR"
mkdir -p "$SEEDS_DIR"

# seed <name> <structure> <query> [arguments of clickhouse local]
seed()
{
    local name=$1 structure=$2 query=$3
    shift 3
    "$CLICKHOUSE_BIN" local --tmp "$@" --param_structure="$structure" \
        --query "INSERT INTO FUNCTION file('$TMP_DIR/$name.vortex', 'Vortex', {structure:String}) $query"
    { printf '%s\n' "$structure"; cat "$TMP_DIR/$name.vortex"; } > "$SEEDS_DIR/$name"
}

seed ints "i8 Int8, i16 Int16, i32 Int32, i64 Int64" \
    "SELECT toInt8(number % 100 - 50), toInt16(number * 7 - 300), toInt32(cityHash64(number) % 65536 - 32768), toInt64(number * number) FROM numbers(200)"
seed uints "u8 UInt8, u16 UInt16, u32 UInt32, u64 UInt64" \
    "SELECT toUInt8(number % 256), toUInt16(number * 13 % 65536), toUInt32(cityHash64(number) % 4294967296), cityHash64(number) FROM numbers(200)"
seed floats "f32 Float32, f64 Float64" \
    "SELECT toFloat32(number / 10), if(number % 17 = 0, nan, number * 1.25) FROM numbers(200)"
seed float_special "f Float64" \
    "SELECT arrayJoin([0., -0., inf, -inf, nan, 1e308, -1e-308, 3.14159])"
seed decimals "d32 Decimal32(2), d64 Decimal64(4), d128 Decimal128(10), d256 Decimal256(20)" \
    "SELECT toDecimal32(number / 7, 2), toDecimal64(number / 3, 4), toDecimal128(number / 11, 10), toDecimal256(number / 13, 20) FROM numbers(100)"
seed bool "b Bool" \
    "SELECT number % 3 = 0 FROM numbers(100)"
seed ipv4 "ip4 IPv4" \
    "SELECT toIPv4(number * 16777259) FROM numbers(50)"
seed enum "e Enum8('a' = 1, 'b' = 2)" \
    "SELECT CAST(number % 2 + 1 AS Enum8('a' = 1, 'b' = 2)) FROM numbers(50)"

seed strings "s String" \
    "SELECT repeat('x', number % 20) || toString(number) FROM numbers(200)"
seed strings_binary "s String" \
    "SELECT repeat('y', number % 7) || toString(number) FROM numbers(200)" --output_format_vortex_string_as_string=0
seed strings_dict "s String" \
    "SELECT ['alpha', 'beta', 'gamma', 'delta'][number % 4 + 1] FROM numbers(1000)"
seed fixed_string "fs FixedString(4)" \
    "SELECT toFixedString(toString(number % 10000), 4) FROM numbers(100)"
seed low_cardinality "lc LowCardinality(String)" \
    "SELECT toLowCardinality(['x', 'y', 'z'][number % 3 + 1]) FROM numbers(300)"
seed low_cardinality_nullable "lc LowCardinality(Nullable(String))" \
    "SELECT toLowCardinality(if(number % 4 = 0, NULL, ['x', 'y'][number % 2 + 1])) FROM numbers(300)"

seed nullable "n Nullable(Int32), ns Nullable(String)" \
    "SELECT if(number % 3 = 0, NULL, toInt32(number)), if(number % 5 = 0, NULL, toString(number)) FROM numbers(200)"
seed all_null "n Nullable(Int64)" \
    "SELECT CAST(NULL AS Nullable(Int64)) FROM numbers(50)"
seed nothing "n Nullable(Nothing)" \
    "SELECT NULL FROM numbers(50)"

seed dates "d Date, d32 Date32, dt DateTime('UTC'), dt64 DateTime64(3, 'UTC'), dt64_6 DateTime64(6, 'UTC')" \
    "SELECT toDate('2020-01-01') + number, toDate32('1900-01-01') + number * 100, toDateTime('2020-01-01 00:00:00', 'UTC') + number * 3600, toDateTime64('2020-01-01 00:00:00.123', 3, 'UTC') + number, toDateTime64('1960-01-01 00:00:00.123456', 6, 'UTC') + number FROM numbers(100)"
seed time64 "t Time64(3)" \
    "SELECT toTime64(number * 600, 3) FROM numbers(100)"

seed arrays "a Array(Int32), sa Array(String), an Array(Nullable(Int64)), aa Array(Array(UInt8))" \
    "SELECT CAST(range(number % 5) AS Array(Int32)), arrayMap(x -> toString(x), range(number % 3)), arrayMap(x -> if(x % 2 = 0, NULL, toInt64(x)), range(number % 4)), [CAST(range(number % 3) AS Array(UInt8)), []] FROM numbers(100)"
seed tuple "t Tuple(a Int32, b String)" \
    "SELECT CAST((number, toString(number)) AS Tuple(a Int32, b String)) FROM numbers(100)"
seed map "m Map(String, Int64)" \
    "SELECT map('k' || toString(number % 3), toInt64(number), 'z', -toInt64(number)) FROM numbers(100)"
seed map_arrays "m Map(String, Array(Int32))" \
    "SELECT CAST(map('k' || toString(number % 3), range(number % 4)) AS Map(String, Array(Int32))) FROM numbers(50)"
seed array_of_tuples "x Array(Tuple(a Nullable(String), b Array(Int32)))" \
    "SELECT CAST([(if(number % 2 = 0, NULL, toString(number)), range(number % 3))] AS Array(Tuple(a Nullable(String), b Array(Int32)))) FROM numbers(50)"

# Data shapes for which Vortex chooses different encodings.
seed sequence "x Int64" \
    "SELECT toInt64(number) FROM numbers(5000)"
seed constant "x Int64, s String" \
    "SELECT 7, 'const' FROM numbers(5000)"
seed runs "x Int32" \
    "SELECT toInt32(intDiv(number, 100)) FROM numbers(5000)"
seed small_range "x UInt64" \
    "SELECT cityHash64(number) % 1000 FROM numbers(5000)"
seed sparse "x Nullable(Int64)" \
    "SELECT if(number % 100 = 0, toInt64(number), NULL) FROM numbers(5000)"
seed decimal_floats "x Float64" \
    "SELECT round(number * 0.01, 2) FROM numbers(5000)"

seed empty "x Int32" \
    "SELECT toInt32(number) FROM numbers(0)"
seed one_row "x UInt64, s String" \
    "SELECT 42, 'hello'"
seed wide "c0 Int32, c1 String, c2 Float64, c3 Nullable(Int64), c4 Array(Int32), c5 Date" \
    "SELECT toInt32(number), toString(number % 37), number / 3, if(number % 2 = 0, NULL, toInt64(number)), CAST(range(number % 4) AS Array(Int32)), toDate('2024-01-01') + number % 30 FROM numbers(500)"

echo "Wrote $(find "$SEEDS_DIR" -type f | wc -l) seeds into $SEEDS_DIR"
