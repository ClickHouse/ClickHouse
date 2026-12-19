#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

url="${CLICKHOUSE_URL}&async_insert=1&wait_for_async_insert=1&async_insert_busy_timeout_ms=100&input_format_detect_utf_bom=1"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS test_async_peekable_utf"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE test_async_peekable_utf (id UInt64, data String) ENGINE = MergeTree ORDER BY id"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS test_async_json_as_string_utf"
${CLICKHOUSE_CLIENT} --query "CREATE TABLE test_async_json_as_string_utf (raw String) ENGINE = MergeTree ORDER BY raw"

# CSV without BOM (exercises header detection on PeekableReadBuffer after setReadBuffer)
printf '1,"plain_csv"\n' \
    | ${CLICKHOUSE_CURL} -sS "${url}&query=INSERT%20INTO%20test_async_peekable_utf%20FORMAT%20CSV" --data-binary @-

# CSV with UTF-16 LE BOM
python3 -c '
import sys
sys.stdout.buffer.write(b"\xff\xfe")
sys.stdout.buffer.write("2,\"csv_utf16le\"\n".encode("utf-16-le"))
' | ${CLICKHOUSE_CURL} -sS "${url}&query=INSERT%20INTO%20test_async_peekable_utf%20FORMAT%20CSV" --data-binary @-

# CSVWithNames with UTF-32 LE BOM
python3 -c '
import sys
sys.stdout.buffer.write(b"\xff\xfe\x00\x00")
sys.stdout.buffer.write("id,data\n3,\"csv_names_utf32le\"\n".encode("utf-32-le"))
' | ${CLICKHOUSE_CURL} -sS "${url}&query=INSERT%20INTO%20test_async_peekable_utf%20FORMAT%20CSVWithNames" --data-binary @-

# TSV with UTF-16 BE BOM
python3 -c '
import sys
sys.stdout.buffer.write(b"\xfe\xff")
sys.stdout.buffer.write("4\ttsv_utf16be\n".encode("utf-16-be"))
' | ${CLICKHOUSE_CURL} -sS "${url}&query=INSERT%20INTO%20test_async_peekable_utf%20FORMAT%20TSV" --data-binary @-

# CustomSeparated with UTF-16 LE BOM
python3 -c '
import sys
sys.stdout.buffer.write(b"\xff\xfe")
sys.stdout.buffer.write("5\tcustom_utf16le\n".encode("utf-16-le"))
' | ${CLICKHOUSE_CURL} -sS "${url}&query=INSERT%20INTO%20test_async_peekable_utf%20FORMAT%20CustomSeparated" --data-binary @-

# JSONAsString with UTF-16 LE BOM
python3 -c '
import sys
sys.stdout.buffer.write(b"\xff\xfe")
sys.stdout.buffer.write("{\"id\": 6, \"data\": \"json_as_string_utf16le\"}\n".encode("utf-16-le"))
' | ${CLICKHOUSE_CURL} -sS "${url}&query=INSERT%20INTO%20test_async_json_as_string_utf%20FORMAT%20JSONAsString" --data-binary @-

${CLICKHOUSE_CLIENT} --query "SELECT id, data FROM test_async_peekable_utf ORDER BY id"
${CLICKHOUSE_CLIENT} --query "SELECT raw FROM test_async_json_as_string_utf ORDER BY raw"

${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS test_async_peekable_utf"
${CLICKHOUSE_CLIENT} --query "DROP TABLE IF EXISTS test_async_json_as_string_utf"
