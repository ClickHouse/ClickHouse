#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

${CLICKHOUSE_CLIENT} -q "CREATE TABLE t_insert_format_param (x UInt64) ENGINE = Memory"

# A query parameter cannot name the format of INSERT, as in the FORMAT clause of SELECT.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&async_insert=0&param_f=CSV&query=INSERT%20INTO%20t_insert_format_param%20FORMAT%20%7Bf%3AIdentifier%7D" --data-binary "1" | grep -o -m1 'SYNTAX_ERROR'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&async_insert=0&param_f=CSV&query=INSERT%20INTO%20t_insert_format_param%20SELECT%20*%20FROM%20input(%27x%20UInt64%27)%20FORMAT%20%7Bf%3AIdentifier%7D" --data-binary "2" | grep -o -m1 'SYNTAX_ERROR'

# A query parameter still names the table of the same statement.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&async_insert=0&param_tb=t_insert_format_param&query=INSERT%20INTO%20%7Btb%3AIdentifier%7D%20FORMAT%20CSV" --data-binary "3"

${CLICKHOUSE_CLIENT} -q "SELECT x FROM t_insert_format_param ORDER BY x"
${CLICKHOUSE_CLIENT} -q "DROP TABLE t_insert_format_param"
