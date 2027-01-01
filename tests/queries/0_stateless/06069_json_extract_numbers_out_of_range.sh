#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# JSON functions return the default for numbers they cannot convert, the JSON type and CAST report why.

$CLICKHOUSE_CLIENT <<'EOF'
SELECT JSONExtract('{"x": 1e300}', 'x', 'Int32');
SELECT JSONExtract('{"x": 1.5}', 'x', 'Variant(Int64, Float64)');
SELECT JSONExtract('{"x": 18446744073709551615}', 'x', 'Int64');
SELECT JSONExtract('{"x": 33333333}', 'x', 'Int16');
SELECT JSONExtractInt('{"x": true}', 'x');
SELECT JSONExtract('[1, true]', 'Array(Dynamic)');
SELECT JSONExtract('{"x": "abc"}', 'x', 'Float64');
SELECT JSONExtract('{"x": "300"}', 'x', 'Int8');
SELECT JSONExtract('{"x": "abc"}', 'x', 'Int32');
SELECT JSONExtract('{"x": "1e100"}', 'x', 'Int32');
SELECT JSONExtract('{"x": "1.5"}', 'x', 'Variant(Int64, Float64)');
SELECT JSONExtract('{"x": null}', 'x', 'Int32') SETTINGS input_format_null_as_default = 0;
SELECT JSONExtract('{"x": null}', 'x', 'LowCardinality(Int32)') SETTINGS input_format_null_as_default = 0;
SELECT JSONExtract('{"x": [1]}', 'x', 'Int32');
SELECT JSONExtract('{"x": [1]}', 'x', 'LowCardinality(Int32)');
SELECT JSONExtract('{"a": 11, "b": 2222, "c": 33333333, "d": 4444444444444444}', 'Tuple(a LowCardinality(Int16), b LowCardinality(Int16), c LowCardinality(Int16), d LowCardinality(Int16))');
SELECT JSONExtractKeysAndValues('{"a": 1, "b": 300}', 'Int8');
SELECT JSONExtractUInt('{"x": -1}', 'x');
SELECT JSONExtractFloat('{"x": "abc"}', 'x');
SELECT JSONExtract('[{"a": 300}, {"a": 1}]', 'Array(JSON(a Int8))');
SELECT JSONExtract('{"x": [300]}', 'x', 'Variant(Tuple(Int8), String)');
SELECT JSONExtract('{"x": {"k": 300}}', 'x', 'Variant(Map(String, Int8), String)');
EOF

$CLICKHOUSE_CLIENT -q "SELECT '{\"a\": 33333333}'::JSON(a Int16)" 2>&1 | grep -o -m1 'cannot convert Int64 value 33333333 to Int16 (while reading path a)'
$CLICKHOUSE_CLIENT -q "SELECT '{\"a\": [300]}'::JSON(a Tuple(Int8))" 2>&1 | grep -o -m1 'cannot convert Int64 value 300 to Int8 (during reading tuple 0 element)'
$CLICKHOUSE_CLIENT -q "SELECT '{\"a\": \"300\"}'::JSON(a Int8)" 2>&1 | grep -o -m1 'value 300 is out of bounds of type Int8'
$CLICKHOUSE_CLIENT -q "SELECT '{\"a\": [1]}'::JSON(a Int32)" 2>&1 | grep -o -m1 'cannot read Int32 value from JSON element: \[1\]'
$CLICKHOUSE_CLIENT -q "SELECT CAST('{\"a\":300}'::JSON(a Int64), 'JSON(a Int8)') SETTINGS json_use_optimized_type_conversion = 0" 2>&1 | grep -o -m1 'cannot convert Int64 value 300 to Int8'
