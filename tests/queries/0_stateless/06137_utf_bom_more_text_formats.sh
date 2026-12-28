#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `input_format_detect_utf_bom`, every text input format converts UTF-16 and UTF-32 input with a byte order mark to UTF-8.

# Prints the text from stdin encoded as UTF-16 LE with a byte order mark.
utf16le() { python3 -c "import sys; sys.stdout.buffer.write(b'\xff\xfe' + sys.stdin.read().encode('utf-16-le'))"; }
utf32be() { python3 -c "import sys; sys.stdout.buffer.write(b'\x00\x00\xfe\xff' + sys.stdin.read().encode('utf-32-be'))"; }

echo "TSKV"
printf 'id=1\tname=Alice\nid=2\tname=Bob\n' | utf16le | $CLICKHOUSE_LOCAL --input_format_detect_utf_bom 1 --input-format TSKV --structure 'id UInt32, name String' -q "SELECT * FROM table"

echo "LineAsString"
printf 'Hello\nПривет\n' | utf16le | $CLICKHOUSE_LOCAL --input_format_detect_utf_bom 1 --input-format LineAsString --structure 'line String' -q "SELECT line, length(line) FROM table"

echo "Regexp"
printf 'id: 1 name: Alice\nid: 2 name: Bob\n' | utf32be | $CLICKHOUSE_LOCAL --input_format_detect_utf_bom 1 --input-format Regexp --structure 'id UInt32, name String' \
    --format_regexp 'id: (\d+) name: (\w+)' --format_regexp_escaping_rule Raw -q "SELECT * FROM table"

echo "Template"
mkdir -p "$CLICKHOUSE_TEST_UNIQUE_NAME"
printf 'id=${id:Escaped}, name=${name:Quoted}' > "$CLICKHOUSE_TEST_UNIQUE_NAME/row.tmpl"
printf "id=1, name='Alice'\nid=2, name='Bob'" | utf16le | $CLICKHOUSE_LOCAL --input_format_detect_utf_bom 1 --input-format Template --structure 'id UInt32, name String' \
    --format_template_row "$PWD/$CLICKHOUSE_TEST_UNIQUE_NAME/row.tmpl" --format_template_rows_between_delimiter $'\n' -q "SELECT * FROM table"
rm -rf "$CLICKHOUSE_TEST_UNIQUE_NAME"

echo "MySQLDump"
printf 'INSERT INTO `t` VALUES (1,'"'"'Alice'"'"'),(2,'"'"'Bob'"'"');\n' | utf16le | $CLICKHOUSE_LOCAL --input_format_detect_utf_bom 1 --input-format MySQLDump --structure 'id UInt32, name String' -q "SELECT * FROM table"

echo "Form"
printf 'id=1&name=Alice' | utf16le | $CLICKHOUSE_LOCAL --input_format_detect_utf_bom 1 --input-format Form --structure 'id UInt32, name String' -q "SELECT * FROM table"

echo "Disabled"
printf 'Hello\n' | utf16le | $CLICKHOUSE_LOCAL --input-format LineAsString --structure 'line String' -q "SELECT hex(line) FROM table LIMIT 1"

# Binary formats are not converted: the bytes of a byte order mark are data there.
echo "RowBinary"
printf '\xff\xfe' | $CLICKHOUSE_LOCAL --input_format_detect_utf_bom 1 --input-format RowBinary --structure 'x UInt16' -q "SELECT x FROM table"
