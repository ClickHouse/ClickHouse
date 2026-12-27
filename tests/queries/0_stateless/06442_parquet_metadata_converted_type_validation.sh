#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Validation of `converted_type`, the way a Parquet leaf was annotated before `logicalType` existed.
# Which physical type each converted type may annotate, and that DECIMAL carries a precision between
# 1 and 38 and a scale between 0 and the precision, is specified by the backward-compatibility rules
# of https://github.com/apache/parquet-format/blob/master/LogicalTypes.md; the same rules decide the
# logical type the annotation decodes to.
# A writer that emits `converted_type` emits the equivalent `logicalType` next to it, and a leaf that
# carries both is read from `logicalType`, so the files here are made by writing unannotated leaves
# with ClickHouse and adding `converted_type` to their schema elements in the footer.

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$WORK_DIR"
trap 'rm -rf "$WORK_DIR"' EXIT

# One unannotated leaf of every physical type that a converted type is checked against.
# `output_format_parquet_string_as_string = 0` keeps `s` a BYTE_ARRAY without a STRING annotation.
$CLICKHOUSE_LOCAL -q "
    INSERT INTO FUNCTION file('$WORK_DIR/src.parquet', Parquet)
    SELECT 1::Int32 AS i32, 2::Int64 AS i64, 'x' AS s, true AS bl, 'abcdefgh'::FixedString(8) AS f8,
        'abcdefghijkl'::FixedString(12) AS f12, 'mnopqrstuvwx'::FixedString(12) AS f12b
    SETTINGS engine_file_truncate_on_insert = 1, output_format_parquet_string_as_string = 0"

python3 - "$WORK_DIR" <<'PY'
import struct, sys

work = sys.argv[1]
# Each annotation is the Thrift compact encoding of `SchemaElement` fields 6/7/8 (`converted_type`,
# `scale`, `precision`; headers 0x25, 0x15, 0x15), appended to an element that ends after field 4.
# The converted types are the ones of `parquet.thrift`, plus 24 for the `NA` of parquet-cpp.
FILES = {
    # One valid annotation per leaf, the first converted type of every group of the rules.
    'valid': [('i32', 6, None), ('i64', 8, None), ('s', 24, None), ('f12', 5, (2, 5)), ('f12b', 21, None)],
    'utf8_on_int32': [('i32', 0, None)],
    'decimal_on_boolean': [('bl', 5, (0, 9))],
    'decimal_without_precision': [('i32', 5, None)],
    'decimal_negative_scale': [('i32', 5, (-1, 5))],
    'decimal_scale_above_precision': [('i32', 5, (3, 2))],
    'date_on_int64': [('i64', 6, None)],
    'time_micros_on_int32': [('i32', 8, None)],
    'interval_on_fixed8': [('f8', 21, None)],
    'unknown_converted_type': [('i32', 22, None)],
}

def zigzag(value):
    assert -64 <= value <= 63
    return bytes([((value << 1) ^ (value >> 31)) & 0xFF])

data = open(work + '/src.parquet', 'rb').read()
size = struct.unpack('<I', data[-8:-4])[0]
head, footer = data[:-8 - size], data[-8 - size:-8]
for name, annotations in FILES.items():
    patched = footer
    for leaf, converted_type, decimal in annotations:
        annotation = b'\x25' + zigzag(converted_type)
        if decimal is not None:
            annotation += b'\x15' + zigzag(decimal[0]) + b'\x15' + zigzag(decimal[1])
        # A schema element ends with its name (field 4, header 0x18) followed by the stop byte, which
        # is where the annotation goes. In the `path_in_schema` of a column chunk the name is instead
        # followed by the next field of the chunk, so the name pinpoints the schema element.
        original = b'\x18' + bytes([len(leaf)]) + leaf.encode() + b'\x00'
        assert patched.count(original) == 1, (name, leaf)
        patched = patched.replace(original, original[:-1] + annotation + b'\x00')
    open(work + '/' + name + '.parquet', 'wb').write(
        head + patched + struct.pack('<I', len(patched)) + b'PAR1')
PY

echo "--- accepted annotations"
$CLICKHOUSE_LOCAL -q "
    SELECT c.1 AS name, c.5 AS physical_type, c.6 AS logical_type
    FROM file('$WORK_DIR/valid.parquet', ParquetMetadata) ARRAY JOIN columns AS c
    ORDER BY name FORMAT TSV"

echo "--- rejected annotations"
# Each of these files carries one invalid annotation, and its whole footer is rejected.
REJECTED=(utf8_on_int32 decimal_on_boolean decimal_without_precision decimal_negative_scale
    decimal_scale_above_precision date_on_int64 time_micros_on_int32 interval_on_fixed8
    unknown_converted_type)
QUERIES=""
for file in "${REJECTED[@]}"; do
    QUERIES="$QUERIES SELECT num_columns FROM file('$WORK_DIR/$file.parquet', ParquetMetadata);"
done
# Reading a footer is cheap and starting a process is not, so all of them go to one process:
# `--ignore-error` continues after a rejected file and reports in the order of the queries.
$CLICKHOUSE_LOCAL --ignore-error -q "$QUERIES" 2>&1 >/dev/null |
    grep -o INCORRECT_DATA | paste -d' ' <(printf '%s\n' "${REJECTED[@]}") -
