#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The schema-mismatch explanation of a failed `INSERT` must not blame a valid `QBit` value or a valid
# cast between container types (an empty array or a tuple of arrays into a `Map`, an array into a
# `QBit`, a geometry into the matching multi-geometry) when only a sibling value fails to parse.

PHRASE="does not match the structure expected by the query"

check() {
    if grep -q "$PHRASE"; then echo "explanation present"; else echo "explanation missing"; fi
}

echo "-- QBit from a JSON array, fractional sibling"
echo '{"a":[1,2],"n":1.5}' | $CLICKHOUSE_LOCAL --input_format_parallel_parsing 0 --query "CREATE TABLE t (a QBit(Float32, 2), n UInt8) ENGINE = Memory; INSERT INTO t FORMAT JSONEachRow" 2>&1 | check

native_cast() {
    echo "-- $2 <- $1"
    $CLICKHOUSE_LOCAL --query "SELECT $1 AS a, 'invalid' AS u FORMAT Native" \
        | $CLICKHOUSE_LOCAL --input_format_native_allow_types_conversion 1 --query "CREATE TABLE t (a $2, u UUID) ENGINE = Memory; INSERT INTO t FORMAT Native" 2>&1 | check
}

native_cast "[]" "Map(String, UInt8)"
native_cast "(['a', 'b'], [3, 4])" "Map(String, UInt8)"
native_cast "[1, 2]::Array(Float32)" "QBit(Float32, 2)"
native_cast "(1, 2)::Point" "MultiPoint"
native_cast "[(1, 2)]::LineString" "MultiLineString"

echo "-- a real mismatch is still explained"
echo '{"a":"x","n":1.5}' | $CLICKHOUSE_LOCAL --input_format_parallel_parsing 0 --query "CREATE TABLE t (a Array(UInt8), n UInt8) ENGINE = Memory; INSERT INTO t FORMAT JSONEachRow" 2>&1 | check
