#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the XLSX format requires the minizip library.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$WORK_DIR"
trap 'rm -rf "$WORK_DIR"' EXIT

$CLICKHOUSE_LOCAL -q "SELECT 'abc' AS s FORMAT XLSX" > "$WORK_DIR/base.xlsx"

python3 - "$WORK_DIR" <<'PYTHON'
import sys
import zipfile

work_dir = sys.argv[1]

def replace_cell(target, replacement):
    with zipfile.ZipFile(f"{work_dir}/base.xlsx") as zin, zipfile.ZipFile(f"{work_dir}/{target}.xlsx", "w", zipfile.ZIP_DEFLATED) as zout:
        for item in zin.infolist():
            content = zin.read(item.filename)
            if item.filename == "xl/worksheets/sheet1.xml":
                content = content.replace(b'<c r="A2" t="inlineStr"><is><t>abc</t></is></c>', replacement)
            zout.writestr(item.filename, content)

# A closing tag that does not match the open element.
replace_cell("mismatched_tag", b'<c r="A2" t="inlineStr"><is><t>abc</x></is></c>')

# Time zone designators in cells of the date type: well-formed ones keep the value as a string, malformed ones are rejected.
for name, value in [("utc", "2024-03-15T10:20:30Z"), ("offset_colon", "2024-03-15T10:20:30+02:00"), ("offset_no_colon", "2024-03-15T10:20:30-0530"),
                    ("offset_hours", "2024-03-15T10:20:30+02"), ("bogus", "2024-03-15T10:20:30+bogus"), ("z_suffix", "2024-03-15T10:20:30Zx"),
                    ("offset_out_of_range", "2024-03-15T10:20:30+25:00"), ("offset_truncated", "2024-03-15T10:20:30+02:0")]:
    replace_cell(name, f'<c r="A2" t="d"><v>{value}</v></c>'.encode())
PYTHON

echo "--- mismatched closing tag"
$CLICKHOUSE_LOCAL -q "SELECT * FROM file('$WORK_DIR/mismatched_tag.xlsx', XLSX)" 2>&1 | grep -o -m1 "INCORRECT_DATA"

echo "--- valid offsets"
for name in utc offset_colon offset_no_colon offset_hours; do
    $CLICKHOUSE_LOCAL -q "SELECT toTypeName(s), s FROM file('$WORK_DIR/$name.xlsx', XLSX)"
done

echo "--- malformed offsets"
for name in bogus z_suffix offset_out_of_range offset_truncated; do
    $CLICKHOUSE_LOCAL -q "DESCRIBE file('$WORK_DIR/$name.xlsx', XLSX)" 2>&1 | grep -o -m1 "INCORRECT_DATA"
done
