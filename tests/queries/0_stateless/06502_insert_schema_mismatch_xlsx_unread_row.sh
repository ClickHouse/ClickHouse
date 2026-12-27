#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The schema-mismatch explanation of a failed `XLSX` / `XLS` `INSERT` must be derived only from the rows
# the parser has reached: a later, unread row must neither create nor suppress the explanation.

PHRASE="does not match the structure expected by the query"

check() {
    if grep -q "$PHRASE"; then echo "explanation present"; else echo "explanation missing"; fi
}

FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_unread_row.xlsx"

insert() {
    # From a file (the explanation is built from the row marker in the message).
    $CLICKHOUSE_LOCAL --query "CREATE TABLE t (a UInt8, n UInt8) ENGINE = Memory; INSERT INTO t FROM INFILE '$FILE' FORMAT XLSX" 2>&1 | check
    # From the inline data (the explanation is built from the row count of the parser).
    $CLICKHOUSE_LOCAL --query "CREATE TABLE t (a UInt8, n UInt8) ENGINE = Memory; INSERT INTO t FORMAT XLSX" < "$FILE" 2>&1 | check
}

echo "-- the first row fails on a fractional number, the text is only in the unread second row"
$CLICKHOUSE_LOCAL --query "SELECT if(number = 0, '1', 'text') AS a, if(number = 0, 1.5, 1.) AS n FROM numbers(2) FORMAT XLSX" > "$FILE"
insert

echo "-- control: the failing row itself has the text"
$CLICKHOUSE_LOCAL --query "SELECT if(number = 0, '1', 'text') AS a, if(number = 0, 1., 1.5) AS n FROM numbers(2) FORMAT XLSX" > "$FILE"
insert

rm -f "$FILE"
