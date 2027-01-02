#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

echo "--- a comment after the last query"
printf 'SELECT 1;\n/* comment */\n' | ${CLICKHOUSE_FORMAT} -n
printf 'SELECT 1;\n/* comment */\n' | ${CLICKHOUSE_FORMAT} -n --comments

echo "--- comments of different kinds between queries"
printf '/* first */ -- second\nSELECT 1;\n/* multi\nline; */\n/* outer /* nested */ outer */\n# third\nSELECT 2;\n-- last' | ${CLICKHOUSE_FORMAT} -n --comments

echo "--- a comment that is not closed"
printf 'SELECT 1;\n/* comment' | ${CLICKHOUSE_FORMAT} -n 2>&1 | grep -o -m1 'SYNTAX_ERROR'
