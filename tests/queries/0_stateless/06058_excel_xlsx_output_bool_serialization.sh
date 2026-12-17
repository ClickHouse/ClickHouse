#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$WORK_DIR"
trap 'rm -rf "$WORK_DIR"' EXIT

# `Bool` is `UInt8` with a serialization that writes `true` and `false`, and `SimpleAggregateFunction(f, Bool)` has this serialization
# under another type name. Such a column must be written as boolean cells: a number cell with the value `true` is not a valid workbook.

function print_row()
{
    python3 - "$1" "$2" <<'PYTHON'
import re
import sys
import zipfile

with zipfile.ZipFile(sys.argv[1]) as archive:
    sheet = archive.read("xl/worksheets/sheet1.xml").decode()
print(re.search(f'<row r="{sys.argv[2]}">.*?</row>', sheet).group(0))
PYTHON
}

echo "--- a constant"
$CLICKHOUSE_LOCAL -q "SELECT CAST(true AS SimpleAggregateFunction(any, Bool)) AS x FORMAT XLSX" > "$WORK_DIR/constant.xlsx"
print_row "$WORK_DIR/constant.xlsx" 2
$CLICKHOUSE_LOCAL -q "
    DESCRIBE file('$WORK_DIR/constant.xlsx', XLSX);
    SELECT * FROM file('$WORK_DIR/constant.xlsx', XLSX);"

echo "--- columns of a table"
STRUCTURE="
    k UInt64,
    plain Bool,
    flag SimpleAggregateFunction(any, Bool),
    last SimpleAggregateFunction(anyLast, Nullable(Bool)),
    bits SimpleAggregateFunction(groupBitAnd, Bool),
    total SimpleAggregateFunction(sum, UInt64),
    ratio SimpleAggregateFunction(max, Float64)"
$CLICKHOUSE_LOCAL -q "
    CREATE TABLE t ($STRUCTURE) ENGINE = AggregatingMergeTree ORDER BY (k, plain);
    INSERT INTO t VALUES (1, true, true, NULL, true, 10, 0.5), (2, false, false, true, false, 20, 1.5), (3, true, true, false, true, 30, 2.5);
    SELECT * FROM t ORDER BY k FORMAT XLSX" > "$WORK_DIR/table.xlsx"
print_row "$WORK_DIR/table.xlsx" 2
print_row "$WORK_DIR/table.xlsx" 3
$CLICKHOUSE_LOCAL -q "
    DESCRIBE file('$WORK_DIR/table.xlsx', XLSX);
    SELECT * FROM file('$WORK_DIR/table.xlsx', XLSX) ORDER BY k;"

echo "--- read back into the same types"
$CLICKHOUSE_LOCAL -q "SELECT * FROM file('$WORK_DIR/table.xlsx', XLSX, '$STRUCTURE') ORDER BY k"
