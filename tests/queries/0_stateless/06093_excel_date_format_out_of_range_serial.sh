#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A number with a date format that is not a valid Excel date (Excel shows `#####` for it) must not make schema inference choose a date type.
WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$WORK_DIR"
trap 'rm -rf "$WORK_DIR"' EXIT

# The style 2 is a date format and the style 4 is a date-time format.
$CLICKHOUSE_LOCAL -q "SELECT toDate('2023-03-15') AS d, toDateTime64('2023-03-15 12:00:00', 3, 'UTC') AS t FORMAT XLSX" > "$WORK_DIR/base.xlsx"

python3 - "$WORK_DIR" <<'PYTHON'
import re
import sys
import zipfile

work_dir = sys.argv[1]

def cell(ref, style, value):
    return f'<c r="{ref}" s="{style}"><v>{value}</v></c>'

header = '<row r="1"><c r="A1" t="inlineStr"><is><t>mixed</t></is></c><c r="B1" t="inlineStr"><is><t>date</t></is></c><c r="C1" t="inlineStr"><is><t>date_time</t></is></c></row>'
rows = [
    f'<row r="2">{cell("A2", 2, 45000)}{cell("B2", 2, -3)}{cell("C2", 4, -0.5)}</row>',
    f'<row r="3">{cell("A3", 2, -3)}{cell("B3", 2, 2958466)}{cell("C3", 4, 2958466.5)}</row>',
]
sheet_data = header + "".join(rows)

def write_workbook(name, sheet_data, date1904=False):
    with zipfile.ZipFile(f"{work_dir}/base.xlsx") as zin, zipfile.ZipFile(f"{work_dir}/{name}.xlsx", "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            content = zin.read(item.filename)
            if date1904 and item.filename == "xl/workbook.xml":
                content = content.replace(b"<bookViews>", b'<workbookPr date1904="1"/><bookViews>')
            if item.filename == "xl/worksheets/sheet1.xml":
                text = content.decode()
                text = re.sub(r"<sheetData>.*</sheetData>", lambda _: f"<sheetData>{sheet_data}</sheetData>", text, flags=re.DOTALL)
                content = text.encode()
            zout.writestr(item.filename, content)

write_workbook("out_of_range", sheet_data)

# The last day of 9999 has a different serial in each date system.
for year, last in [(1900, 2958465), (1904, 2957003)]:
    rows = [
        f'<row r="2">{cell("A2", 2, last)}{cell("B2", 2, last + 1)}{cell("C2", 4, last + 1.5)}</row>',
        f'<row r="3">{cell("A3", 2, last + 1)}{cell("B3", 2, last + 2)}{cell("C3", 4, last + 0.9999999995)}</row>',
    ]
    write_workbook(f"limit_{year}", header + "".join(rows), date1904=year == 1904)
PYTHON

echo "--- schema inference"
$CLICKHOUSE_LOCAL -q "DESCRIBE file('$WORK_DIR/out_of_range.xlsx')"
echo "--- data"
$CLICKHOUSE_LOCAL -q "SELECT * FROM file('$WORK_DIR/out_of_range.xlsx')"

for year in 1900 1904; do
    echo "--- $year"
    $CLICKHOUSE_LOCAL -q "SELECT *, toTypeName(mixed), toTypeName(date), toTypeName(date_time) FROM file('$WORK_DIR/limit_$year.xlsx')"
done
