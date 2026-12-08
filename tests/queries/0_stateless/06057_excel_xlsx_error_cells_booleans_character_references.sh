#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$WORK_DIR"
trap 'rm -rf "$WORK_DIR"' EXIT

$CLICKHOUSE_LOCAL -q "SELECT 'abc' AS s FORMAT XLSX" > "$WORK_DIR/base.xlsx"

python3 - "$WORK_DIR" <<'PYTHON'
import re
import sys
import zipfile

work_dir = sys.argv[1]

def make(target, rows, dimension=None):
    """Writes a workbook whose sheet has the given rows: pairs of the row number and the list of its cells."""
    sheet_data = "".join(f'<row r="{number}">{"".join(cells)}</row>' for number, cells in rows)
    with zipfile.ZipFile(f"{work_dir}/base.xlsx") as zin, zipfile.ZipFile(f"{work_dir}/{target}.xlsx", "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            content = zin.read(item.filename)
            if item.filename == "xl/worksheets/sheet1.xml":
                text = content.decode()
                text = re.sub(r"<sheetData>.*</sheetData>", lambda _: f"<sheetData>{sheet_data}</sheetData>", text, flags=re.DOTALL)
                if dimension:
                    text = text.replace("<sheetViews>", f'<dimension ref="{dimension}"/><sheetViews>')
                content = text.encode()
            zout.writestr(item.filename, content)

def string(ref, value):
    return f'<c r="{ref}" t="inlineStr"><is><t>{value}</t></is></c>'

def number(ref, value):
    return f'<c r="{ref}"><v>{value}</v></c>'

def error(ref, value="#N/A"):
    return f'<c r="{ref}" t="e"><v>{value}</v></c>'

def boolean(ref, value):
    return f'<c r="{ref}" t="b"><v>{value}</v></c>'

# A table without a header whose first column has only errors, like a column of failed lookups. The sheet has no `dimension` element,
# so the leftmost used column is found by scanning the cells. The second file has the element, as Excel writes it.
lookup_column = [
    (1, [error("A1"), number("B1", 1), string("C1", "x")]),
    (2, [error("A2", "#DIV/0!"), number("B2", 2), string("C2", "y")]),
    (3, [error("A3"), number("B3", 3), string("C3", "z")]),
]
make("lookup_column", lookup_column)
make("lookup_column_with_dimension", lookup_column, dimension="A1:C3")

# Rows that have only a cell with an error, and a row that is missing in the file.
make("error_rows", [
    (1, [string("A1", "v")]),
    (2, [number("A2", 1)]),
    (3, [error("A3", "#DIV/0!")]),
    (5, [number("A5", 3)]),
])

# A lone cell above and to the left of a table: a cell with an error takes the same place as a cell with a number.
table = [
    (2, [string("B2", "a"), string("C2", "b")]),
    (3, [number("B3", 10), string("C3", "x")]),
    (4, [number("B4", 30), string("C4", "z")]),
]
make("lone_error", [(1, [error("A1")])] + table)
make("lone_number", [(1, [number("A1", 7)])] + table)

# A cell with an error in the first row: the row is not a header.
make("error_in_first_row", [
    (1, [string("A1", "id"), error("B1")]),
    (2, [number("A2", 1), number("B2", 2)]),
])

# Boolean cells: the valid representations, and a cell without a cached value.
make("booleans", [
    (1, [string("A1", "flag"), string("B1", "n")]),
    (2, [boolean("A2", "1"), number("B2", 1)]),
    (3, [boolean("A3", "0"), number("B3", 2)]),
    (4, [boolean("A4", "true"), number("B4", 3)]),
    (5, [boolean("A5", "false"), number("B5", 4)]),
    (6, [boolean("A6", ""), number("B6", 5)]),
])
for name, value in [("bad_boolean_number", "2"), ("bad_boolean_case", "TRUE")]:
    make(name, [(1, [string("A1", "flag")]), (2, [boolean("A2", value)])])

# Numeric character references: the characters that XML allows, at the boundaries of the ranges, and the ones that it does not.
make("valid_references", [
    (1, [string("A1", "s")]),
    (2, [string("A2", "&#x41;&#66;")]),
    (3, [string("A3", "a&#9;&#10;&#13;&#x20;b")]),
    (4, [string("A4", "&#xD7FF;&#xE000;&#xFFFD;")]),
    (5, [string("A5", "&#x10000;&#x1F600;&#x10FFFF;")]),
])
for name, value in [("zero", "&#0;"), ("control", "&#x1F;"), ("surrogate", "&#xD800;"), ("noncharacter", "&#xFFFE;"), ("too_large", "&#x110000;")]:
    make(f"bad_reference_{name}", [(1, [string("A1", "s")]), (2, [string("A2", f"a{value}b")])])
PYTHON

echo "--- a column of errors keeps its place"
for name in lookup_column lookup_column_with_dimension; do
    $CLICKHOUSE_LOCAL -q "
        DESCRIBE file('$WORK_DIR/$name.xlsx', XLSX);
        SELECT * FROM file('$WORK_DIR/$name.xlsx', XLSX);
        SELECT * FROM file('$WORK_DIR/$name.xlsx', XLSX, 'lookup Nullable(String), n UInt64, s String');"
done

echo "--- a row with only an error is not an empty row"
$CLICKHOUSE_LOCAL -q "
    SELECT * FROM file('$WORK_DIR/error_rows.xlsx', XLSX);
    SELECT '-';
    SELECT * FROM file('$WORK_DIR/error_rows.xlsx', XLSX) SETTINGS input_format_excel_skip_empty_rows = 0;"

echo "--- a lone cell outside of a table: an error is like any other value"
for name in lone_error lone_number; do
    $CLICKHOUSE_LOCAL -q "
        SELECT * FROM file('$WORK_DIR/$name.xlsx', XLSX, 'c1 Nullable(Int64), c2 Nullable(String), c3 Nullable(String)');
        SELECT * FROM file('$WORK_DIR/$name.xlsx', XLSX) SETTINGS input_format_excel_range = 'B2';"
done

echo "--- an error in the first row: not a header"
$CLICKHOUSE_LOCAL -q "
    DESCRIBE file('$WORK_DIR/error_in_first_row.xlsx', XLSX);
    SELECT * FROM file('$WORK_DIR/error_in_first_row.xlsx', XLSX);"

echo "--- booleans"
$CLICKHOUSE_LOCAL -q "
    DESCRIBE file('$WORK_DIR/booleans.xlsx', XLSX);
    SELECT * FROM file('$WORK_DIR/booleans.xlsx', XLSX);"
for name in bad_boolean_number bad_boolean_case; do
    $CLICKHOUSE_LOCAL -q "SELECT * FROM file('$WORK_DIR/$name.xlsx', XLSX)" 2>&1 | grep -o -m1 "Invalid boolean value '[^']*' in an XLSX sheet"
    $CLICKHOUSE_LOCAL -q "SELECT * FROM file('$WORK_DIR/$name.xlsx', XLSX, 'flag Bool')" 2>&1 | grep -o -m1 "INCORRECT_DATA"
done

echo "--- numeric character references"
$CLICKHOUSE_LOCAL -q "SELECT hex(s), isValidUTF8(s) FROM file('$WORK_DIR/valid_references.xlsx', XLSX)"
for name in zero control surrogate noncharacter too_large; do
    $CLICKHOUSE_LOCAL -q "SELECT hex(s) FROM file('$WORK_DIR/bad_reference_$name.xlsx', XLSX, 's String')" 2>&1 \
        | grep -o -m1 "refers to a character that is not allowed in XML\|invalid numeric character reference" | head -1
done
