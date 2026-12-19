#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The schema-mismatch explanation of a failed `INSERT` must not blame a valid column when only a
# sibling column fails to parse.

PHRASE="does not match the structure expected by the query"

check() {
    if grep -q "$PHRASE"; then echo "explanation present"; else echo "explanation missing"; fi
}

echo "-- CSV: leading whitespace before a number is skipped by the parser"
printf ' 01,1.5\n' | $CLICKHOUSE_LOCAL --input_format_parallel_parsing=0 --input_format_csv_detect_header=0 \
    --input_format_csv_trim_whitespaces=0 \
    --query "CREATE TABLE t (a UInt8, n UInt8) ENGINE = Memory; INSERT INTO t FORMAT CSV" 2>&1 | check
printf ' 01,1\n' | $CLICKHOUSE_LOCAL --input_format_csv_detect_header=0 --input_format_csv_trim_whitespaces=0 \
    --structure "a UInt8, n UInt8" --input-format CSV --query "SELECT * FROM table"
echo "-- CSV: genuine text with leading whitespace is still explained"
printf ' x,1.5\n' | $CLICKHOUSE_LOCAL --input_format_parallel_parsing=0 --input_format_csv_detect_header=0 \
    --input_format_csv_trim_whitespaces=0 \
    --query "CREATE TABLE t (a UInt8, n UInt8) ENGINE = Memory; INSERT INTO t FORMAT CSV" 2>&1 | check

echo "-- JSONEachRow: Map read as an array of pairs of different shapes"
SETTINGS="--input_format_json_map_as_array_of_tuples=1 --input_format_json_named_tuples_as_objects=0"
echo '{"m":[[1,1],["2","3"]],"n":1.5}' | $CLICKHOUSE_LOCAL --input_format_parallel_parsing=0 $SETTINGS \
    --query "CREATE TABLE t (m Map(UInt8, UInt8), n UInt8) ENGINE = Memory; INSERT INTO t FORMAT JSONEachRow" 2>&1 | check
echo '{"m":[[1,1],["2","3"]],"n":1}' | $CLICKHOUSE_LOCAL $SETTINGS \
    --structure "m Map(UInt8, UInt8), n UInt8" --input-format JSONEachRow --query "SELECT * FROM table"
