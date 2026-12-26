#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The error is in the second row, so the diagnostics must not report an error in the first one.
SETTINGS="SETTINGS input_format_tsv_crlf_end_of_line = 1, input_format_parallel_parsing = 0"
${CLICKHOUSE_LOCAL} -q "SELECT * FROM format(TSV, 'x UInt8, s String', '1\tab\r\n2x\tcd\r\n') $SETTINGS" 2>&1 | grep -E '^(Row|Column|ERROR)'
${CLICKHOUSE_LOCAL} -q "SELECT * FROM format(TSV, 's String, x UInt8', 'ab\t1\r\ncd\t2x\r\n') $SETTINGS" 2>&1 | grep -E '^(Row|Column|ERROR)'
${CLICKHOUSE_LOCAL} -q "SELECT * FROM format(TSV, 'x UInt8, a Array(UInt8)', '1\t[1]\r\n2x\t[2]\r\n') $SETTINGS" 2>&1 | grep -E '^(Row|Column|ERROR)'
