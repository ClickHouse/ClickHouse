#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A LogsQL double-quoted string is a Go interpreted string literal (the rule named in
# src/Parsers/LogsQL/LogsQLLexer.cpp, decodeDoubleQuoted; https://go.dev/ref/spec#String_literals):
# \xHH takes exactly two hexadecimal digits, \uHHHH and \UHHHHHHHH take four and eight hexadecimal
# digits and must denote a code point of at most 10FFFF, and \NNN takes exactly three octal digits
# whose value is at most 255. Only the closing quote ends the string: a newline does not, and
# neither does the end of the query. Every spelling rejected below is rejected by Go as well.
# Each query is passed as a whole query text, so that a string cut short by the end of the text is
# reported as unterminated instead of continuing into a following statement.

$CLICKHOUSE_CLIENT -q "CREATE TABLE logs_06022 (\`_time\` DateTime, \`_msg\` String) ENGINE = MergeTree ORDER BY _time"
$CLICKHOUSE_CLIENT -q "INSERT INTO logs_06022 VALUES ('2024-01-01 00:00:01', 'A0B'), ('2024-01-01 00:00:02', concat('A', char(128), 'B')), ('2024-01-01 00:00:03', concat('A', char(192), 'B'))"

logsql() { $CLICKHOUSE_CLIENT --enable_logsql_dialect 1 --logsql_table logs_06022 --dialect logsql -q "$1"; }
# Only the name of the error code is asserted, never the text of the message.
bad() { logsql "$1" |& grep -om1 SYNTAX_ERROR; }

# An octal escape stands for one byte, whether or not that byte is printable or valid UTF-8 on its
# own: \060 is '0', \200 is the byte 80 and \300 is the byte C0. Exactly one row of the table is
# equal to each of the three decoded strings, so a count of 1 shows the byte decoded as expected.
logsql '_msg:="A\060B" | count()'
logsql '_msg:="A\200B" | count()'
logsql '_msg:="A\300B" | count()'

# A string that is never closed: with a newline inside it, and with a backslash as the last
# character of the query.
bad $'_msg:"a\nb"'
bad '_msg:"a\'

# \x with fewer than two characters left in the query, and with a first digit that is not hexadecimal.
bad '_msg:"a\x'
bad '_msg:"a\xZ1"'

# \u with fewer than four characters left in the query, with a digit that is not hexadecimal,
# and \U with a code point above the largest one.
bad '_msg:"a\u12'
bad '_msg:"a\u12Z4"'
bad '_msg:"a\U00110000"'

# An octal escape with fewer than three characters left in the query, with a second or a third
# character outside 0-7, and with a value above 255.
bad '_msg:"a\12'
bad '_msg:"a\1/2"'
bad '_msg:"a\192"'
bad '_msg:"a\11/"'
bad '_msg:"a\118"'
bad '_msg:"a\500"'
bad '_msg:"a\600"'
bad '_msg:"a\700"'

$CLICKHOUSE_CLIENT -q "DROP TABLE logs_06022"
