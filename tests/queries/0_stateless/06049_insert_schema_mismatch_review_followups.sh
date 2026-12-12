#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The schema-mismatch explanation of a failed `INSERT` must not blame a valid column when only a
# sibling column fails, and computing it must not have side effects or cost the plain schema inference.

PHRASE="does not match the structure expected by the query"

check() {
    if grep -q "$PHRASE"; then echo "explanation present"; else echo "explanation missing"; fi
}

echo "-- CSV: an empty field is filled with the default of Bool and Array"
for type in 'Bool' 'Array(UInt8)'; do
    printf ',1.5\n' | $CLICKHOUSE_LOCAL --input_format_parallel_parsing=0 --input_format_csv_detect_header=0 \
        --input_format_csv_missing_nullable_as_empty_string=1 \
        --query "CREATE TABLE t (a $type, n UInt8) ENGINE = Memory; INSERT INTO t FORMAT CSV" 2>&1 | check
    printf ',1\n' | $CLICKHOUSE_LOCAL --input_format_csv_detect_header=0 --input_format_csv_missing_nullable_as_empty_string=1 \
        --structure "a $type, n UInt8" --input-format CSV --query "SELECT * FROM table"
done
echo "-- CSV: a non-empty invalid Bool text is still explained"
printf 'x,1.5\n' | $CLICKHOUSE_LOCAL --input_format_parallel_parsing=0 --input_format_csv_detect_header=0 \
    --query "CREATE TABLE t (a Bool, n UInt8) ENGINE = Memory; INSERT INTO t FORMAT CSV" 2>&1 | check

echo "-- BSONEachRow: a document is read into an unnamed Tuple by the implicit names"
bson_document() {
    python3 -c "
import struct, sys
def doc(body): return struct.pack('<i', len(body) + 5) + body + b'\0'
members = b'\x022\0' + struct.pack('<i', 5) + b'text\0' + b'\x101\0' + struct.pack('<i', 1)
n = $1
uuid = b'\x05u\0' + struct.pack('<i', n) + b'\x04' + b'A' * n
sys.stdout.buffer.write(doc(b'\x03a\0' + doc(members) + uuid))
"
}
bson_document 4 | $CLICKHOUSE_LOCAL \
    --query "CREATE TABLE t (a Tuple(UInt8, String), u UUID) ENGINE = Memory; INSERT INTO t FORMAT BSONEachRow" 2>&1 | check
bson_document 16 | $CLICKHOUSE_LOCAL --structure "a Tuple(UInt8, String), u UUID" --input-format BSONEachRow \
    --query "SELECT a FROM table"

echo "-- Native: an array of pairs is cast into a Map and back"
$CLICKHOUSE_LOCAL --query "SELECT [('k', toUInt8(1))] AS a, 'invalid' AS u FORMAT Native" | $CLICKHOUSE_LOCAL \
    --input_format_native_allow_types_conversion=1 \
    --query "CREATE TABLE t (a Map(String, UInt8), u UUID) ENGINE = Memory; INSERT INTO t FORMAT Native" 2>&1 | check
$CLICKHOUSE_LOCAL --query "SELECT map('k', toUInt8(1)) AS a, 'invalid' AS u FORMAT Native" | $CLICKHOUSE_LOCAL \
    --input_format_native_allow_types_conversion=1 \
    --query "CREATE TABLE t (a Array(Tuple(String, UInt8)), u UUID) ENGINE = Memory; INSERT INTO t FORMAT Native" 2>&1 | check
$CLICKHOUSE_LOCAL --query "SELECT [('k', toUInt8(1))] AS a, toUUID('00000000-0000-0000-0000-000000000001') AS u FORMAT Native" \
    | $CLICKHOUSE_LOCAL --input_format_native_allow_types_conversion=1 --structure "a Map(String, UInt8), u UUID" \
        --input-format Native --query "SELECT a FROM table"

echo "-- the diagnostic replay does not create another errors file"
ERRORS_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_errors"
rm -rf "$ERRORS_DIR"
mkdir -p "$ERRORS_DIR"
printf 'text\n' | $CLICKHOUSE_LOCAL --input_format_parallel_parsing=0 --input_format_tsv_detect_header=0 \
    --input_format_record_errors_file_path="$ERRORS_DIR/errors.csv" \
    --query "CREATE TABLE t (x UInt8) ENGINE = Memory; INSERT INTO t FORMAT TSV" 2>&1 | check
ls "$ERRORS_DIR"
rm -rf "$ERRORS_DIR"

echo "-- the schema inference of JSON does not read past the metadata"
JSON_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.json"
python3 -c 'print("{\"meta\":[{\"name\":\"x\",\"type\":\"UInt8\"}]," + " " * (8 << 20) + "\"data\":[{\"x\":1}]}", end="")' > "$JSON_FILE"
$CLICKHOUSE_LOCAL --print-profile-events --storage_file_read_method=pread --input_format_max_bytes_to_read_for_schema_inference=128 \
    --query "DESCRIBE TABLE file('$JSON_FILE', 'JSON')" 2>&1 \
    | grep -oE 'ReadBufferFromFileDescriptorReadBytes: [0-9]+' \
    | awk '{ print ($2 < 4194304) ? "bounded" : "read " $2 " bytes" }'
rm -f "$JSON_FILE"
