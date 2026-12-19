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

csv_insert() {
    $CLICKHOUSE_LOCAL --input_format_parallel_parsing=0 --input_format_csv_detect_header=0 \
        --query "CREATE TABLE t ($1, n UInt8) ENGINE = Memory; INSERT INTO t FORMAT $2" 2>&1 | check
}

echo "-- a lowercase format name reads Tuple elements from separate CSV fields too"
echo '1,2,1.5' | csv_insert "a Tuple(UInt8, UInt8)" csv
echo '1,2,1' | csv_insert "a Tuple(UInt8, UInt8)" csv

echo "-- an unquoted Array / Map field inferred as String is valid text of the destination"
echo '[1],1.5' | csv_insert "a Array(UInt8)" CSV
echo "{'k':1},1.5" | csv_insert "a Map(String, UInt8)" CSV
echo '[1],1' | csv_insert "a Array(UInt8)" CSV
echo "-- genuine text is still explained"
echo 'abc,1.5' | csv_insert "a Array(UInt8)" CSV

echo "-- XLSX: a date cell holds a serial number, valid for a numeric column"
FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_date.xlsx"
$CLICKHOUSE_LOCAL --query "SELECT toDate('2020-01-01') AS a, 1.5 AS n FORMAT XLSX" > "$FILE"
$CLICKHOUSE_LOCAL --query "CREATE TABLE t (a UInt32, n UInt8) ENGINE = Memory; INSERT INTO t FROM INFILE '$FILE' FORMAT XLSX" 2>&1 | check
$CLICKHOUSE_LOCAL --query "SELECT toDate('2020-01-01') AS a, 1 AS n FORMAT XLSX" > "$FILE"
$CLICKHOUSE_LOCAL --query "CREATE TABLE t (a UInt32, n UInt8) ENGINE = Memory; INSERT INTO t FROM INFILE '$FILE' FORMAT XLSX; SELECT * FROM t"
echo "-- XLSX: the serial number also goes into the wide integers and Decimal128 / Decimal256"
$CLICKHOUSE_LOCAL --query "SELECT toDate('2020-01-01') AS a, 1.5 AS n FORMAT XLSX" > "$FILE"
for type in UInt128 Int128 Int256 "Decimal(38, 0)" "Decimal(76, 0)"; do
    $CLICKHOUSE_LOCAL --query "CREATE TABLE t (a $type, n UInt8) ENGINE = Memory; INSERT INTO t FROM INFILE '$FILE' FORMAT XLSX" 2>&1 | check
done
$CLICKHOUSE_LOCAL --query "SELECT toDate('2020-01-01') AS a, 1 AS n FORMAT XLSX" > "$FILE"
for type in UInt128 Int128 Int256 "Decimal(38, 0)" "Decimal(76, 0)"; do
    $CLICKHOUSE_LOCAL --query "CREATE TABLE t (a $type, n UInt8) ENGINE = Memory; INSERT INTO t FROM INFILE '$FILE' FORMAT XLSX; SELECT * FROM t"
done
rm -f "$FILE"
