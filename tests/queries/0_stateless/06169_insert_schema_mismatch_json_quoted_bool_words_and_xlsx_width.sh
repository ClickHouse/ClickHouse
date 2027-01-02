#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The schema-mismatch explanation of a failed `INSERT` must not blame a valid column when only a
# sibling value fails to parse.

PHRASE="does not match the structure expected by the query"

check() {
    if grep -q "$PHRASE"; then echo "explanation present"; else echo "explanation missing"; fi
}

json_insert() {
    $CLICKHOUSE_LOCAL --input_format_parallel_parsing=0 "${@:2}" \
        --query "CREATE TABLE t ($1, n UInt8) ENGINE = Memory; INSERT INTO t FORMAT JSONEachRow" 2>&1 | check
}

echo "-- JSONEachRow: quoted boolean words are valid for UInt8 / Int8"
echo '{"a":"true","n":1.5}' | json_insert "a UInt8"
echo '{"a":"false","n":1.5}' | json_insert "a Int8"
echo '{"a":["true"],"n":1.5}' | json_insert "a Array(UInt8)"
echo '{"a":"true","n":1}' | $CLICKHOUSE_LOCAL --structure "a UInt8, n UInt8" --input-format JSONEachRow --query "SELECT * FROM table"
echo "-- JSONEachRow: and for the other numeric types under input_format_json_read_bools_as_numbers"
echo '{"a":"true","n":1.5}' | json_insert "a UInt32" --input_format_json_read_bools_as_numbers=1
echo '{"a":"true","n":1.5}' | json_insert "a UInt32" --input_format_json_read_bools_as_numbers=0
echo "-- JSONEachRow: genuine text is still explained"
echo '{"a":"x","n":1.5}' | json_insert "a UInt8"

echo "-- XLSX: the parser ignores the cells after the requested columns"
FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}.xlsx"
$CLICKHOUSE_LOCAL --query "SELECT 1.5 AS n, 42 AS ignored FORMAT XLSX" > "$FILE"
$CLICKHOUSE_LOCAL --query "CREATE TABLE t (n UInt8) ENGINE = Memory; INSERT INTO t FROM INFILE '$FILE' FORMAT XLSX" 2>&1 | check
$CLICKHOUSE_LOCAL --query "SELECT 'abc' AS n, 42 AS ignored FORMAT XLSX" > "$FILE"
$CLICKHOUSE_LOCAL --query "CREATE TABLE t (n UInt8) ENGINE = Memory; INSERT INTO t FROM INFILE '$FILE' FORMAT XLSX" 2>&1 | check
rm -f "$FILE"
