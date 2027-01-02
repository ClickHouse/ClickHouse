#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The structure-mismatch explanation must not blame valid fields when a sibling field fails to parse:
# a whitespace-prefixed CSV `Bool` / `Array`, a JSON map whose pairs are inferred as a heterogeneous
# `Tuple`, and a typed query parameter in `Values` that is converted to the column type.

PHRASE="does not match the structure expected by the query"

check() {
    if grep -q "$PHRASE"; then echo "explanation present"; else echo "explanation missing"; fi
}

CSV_SETTINGS="--input_format_csv_detect_header=0 --input_format_csv_trim_whitespaces=0 --input_format_parallel_parsing=0"

echo "-- CSV: leading space before Bool / Array"
printf ' yes,1\n' | $CLICKHOUSE_LOCAL $CSV_SETTINGS --query "CREATE TABLE t (a Bool, n UInt8) ENGINE = Memory; INSERT INTO t FORMAT CSV" && echo "inserted"
printf ' yes,1.5\n' | $CLICKHOUSE_LOCAL $CSV_SETTINGS --query "CREATE TABLE t (a Bool, n UInt8) ENGINE = Memory; INSERT INTO t FORMAT CSV" 2>&1 | check
printf ' [1],1\n' | $CLICKHOUSE_LOCAL $CSV_SETTINGS --query "CREATE TABLE t (a Array(UInt8), n UInt8) ENGINE = Memory; INSERT INTO t FORMAT CSV" && echo "inserted"
printf ' [1],1.5\n' | $CLICKHOUSE_LOCAL $CSV_SETTINGS --query "CREATE TABLE t (a Array(UInt8), n UInt8) ENGINE = Memory; INSERT INTO t FORMAT CSV" 2>&1 | check
echo "-- CSV: invalid Bool / Array text is still explained"
printf ' x,1.5\n' | $CLICKHOUSE_LOCAL $CSV_SETTINGS --query "CREATE TABLE t (a Bool, n UInt8) ENGINE = Memory; INSERT INTO t FORMAT CSV" 2>&1 | check
printf ' [x],1.5\n' | $CLICKHOUSE_LOCAL $CSV_SETTINGS --query "CREATE TABLE t (a Array(UInt8), n UInt8) ENGINE = Memory; INSERT INTO t FORMAT CSV" 2>&1 | check

JSON_SETTINGS="--input_format_json_map_as_array_of_tuples=1 --input_format_json_named_tuples_as_objects=0 --input_format_json_infer_array_of_dynamic_from_array_of_different_types=0 --input_format_json_read_numbers_as_strings=0 --input_format_parallel_parsing=0"

echo "-- JSONEachRow: map pairs inferred as a heterogeneous Tuple"
printf '{"m":[[1,1],["2","3"]],"n":1}\n' | $CLICKHOUSE_LOCAL $JSON_SETTINGS --query "CREATE TABLE t (m Map(UInt8, UInt8), n UInt8) ENGINE = Memory; INSERT INTO t FORMAT JSONEachRow" && echo "inserted"
printf '{"m":[[1,1],["2","3"]],"n":1.5}\n' | $CLICKHOUSE_LOCAL $JSON_SETTINGS --query "CREATE TABLE t (m Map(UInt8, UInt8), n UInt8) ENGINE = Memory; INSERT INTO t FORMAT JSONEachRow" 2>&1 | check
echo "-- JSONEachRow: invalid pairs are still explained"
printf '{"m":[[1,1],["x","y"]],"n":1.5}\n' | $CLICKHOUSE_LOCAL $JSON_SETTINGS --query "CREATE TABLE t (m Map(UInt8, UInt8), n UInt8) ENGINE = Memory; INSERT INTO t FORMAT JSONEachRow" 2>&1 | check
printf '{"m":[[1,1],["2","3","4"]],"n":1.5}\n' | $CLICKHOUSE_LOCAL $JSON_SETTINGS --query "CREATE TABLE t (m Map(UInt8, UInt8), n UInt8) ENGINE = Memory; INSERT INTO t FORMAT JSONEachRow" 2>&1 | check

echo "-- Values: typed query parameters converted to the column type"
$CLICKHOUSE_LOCAL --param_x=1970-01-02 --query "CREATE TABLE t (a UInt8, u UUID) ENGINE = Memory; INSERT INTO t VALUES ({x:Date}, '00000000-0000-0000-0000-000000000001'); SELECT a FROM t" < /dev/null
$CLICKHOUSE_LOCAL --param_x=1970-01-02 --query "CREATE TABLE t (a UInt8, u UUID) ENGINE = Memory; INSERT INTO t VALUES ({x:Date}, 'bad')" < /dev/null 2>&1 | check
$CLICKHOUSE_LOCAL --param_x=1.5 --query "CREATE TABLE t (a Float64, u UUID) ENGINE = Memory; INSERT INTO t VALUES ({x:Decimal32(2)}, 'bad')" < /dev/null 2>&1 | check
