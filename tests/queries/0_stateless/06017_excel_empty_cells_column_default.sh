#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$WORK_DIR"
trap 'rm -rf "$WORK_DIR"' EXIT

# Empty cells inserted into non-`Nullable` columns must be replaced with the column's `DEFAULT` expression,
# like `\N` in `CSV` with `input_format_null_as_default`. Empty cells of `Nullable` columns stay `NULL`.
$CLICKHOUSE_LOCAL -q "
    SELECT number AS y, if(number % 2 = 0, NULL, number * 100) AS x, if(number % 2 = 0, NULL, toString(number)) AS s, if(number % 2 = 0, NULL, number) AS n
    FROM numbers(4) FORMAT XLSX" > "$WORK_DIR/empty_cells.xlsx"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_excel_defaults;
    CREATE TABLE t_excel_defaults (y UInt64, x UInt64 DEFAULT y + 10, s LowCardinality(String) DEFAULT 'def' || toString(y), n Nullable(UInt64) DEFAULT 42) ENGINE = Memory;
"

$CLICKHOUSE_CLIENT --input_format_null_as_default 1 --input_format_defaults_for_omitted_fields 1 \
    -q "INSERT INTO t_excel_defaults FORMAT XLSX" < "$WORK_DIR/empty_cells.xlsx"
$CLICKHOUSE_CLIENT -q "SELECT * FROM t_excel_defaults ORDER BY y"

# With `input_format_defaults_for_omitted_fields` disabled, the default value of the type is inserted.
$CLICKHOUSE_CLIENT -q "TRUNCATE TABLE t_excel_defaults"
$CLICKHOUSE_CLIENT --input_format_null_as_default 1 --input_format_defaults_for_omitted_fields 0 \
    -q "INSERT INTO t_excel_defaults FORMAT XLSX" < "$WORK_DIR/empty_cells.xlsx"
$CLICKHOUSE_CLIENT -q "SELECT * FROM t_excel_defaults ORDER BY y"

# The same through `clickhouse-local` with `INFILE`, the scenario from the review.
# The columns are matched by position, so the table has the same first columns as the file; the rest are ignored.
$CLICKHOUSE_LOCAL -q "
    SET input_format_null_as_default = 1, input_format_defaults_for_omitted_fields = 1;
    CREATE TABLE t (y UInt64, x UInt64 DEFAULT y + 10) ENGINE = Memory;
    INSERT INTO t FROM INFILE '$WORK_DIR/empty_cells.xlsx' FORMAT XLSX;
    SELECT x, y FROM t ORDER BY y;
" 2>&1

$CLICKHOUSE_CLIENT -q "DROP TABLE t_excel_defaults"

# D5 and E5 are empty in both workbooks. Neither enum contains the underlying integer default of zero.
for file in "$CUR_DIR/data_excel/sample.xlsx" "$CUR_DIR/data_excel/sample.xls"; do
    $CLICKHOUSE_LOCAL -q "
        SELECT e8, toInt8(e8), e16, toInt16(e16)
        FROM file('$file', auto, 'e8 Enum8(\\'a\\' = 1, \\'b\\' = 2), e16 Enum16(\\'x\\' = -300, \\'y\\' = 300)')
        SETTINGS input_format_excel_range = 'D5:E5', input_format_excel_header = 0,
                 input_format_excel_skip_empty_rows = 0, input_format_null_as_default = 1"

    # A nullable enum must keep the empty cell as NULL even when its nested type has a nonzero default.
    $CLICKHOUSE_LOCAL -q "
        SELECT isNull(e8), isNull(e16)
        FROM file('$file', auto, 'e8 Nullable(Enum8(\\'a\\' = 1, \\'b\\' = 2)), e16 Nullable(Enum16(\\'x\\' = -300, \\'y\\' = 300))')
        SETTINGS input_format_excel_range = 'D5:E5', input_format_excel_header = 0,
                 input_format_excel_skip_empty_rows = 0, input_format_null_as_default = 1"
done
