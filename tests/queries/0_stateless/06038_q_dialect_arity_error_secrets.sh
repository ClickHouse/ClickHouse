#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The exception of a call of a function of the `q` dialect with too many arguments does not have the text of the
# function, which can hold the credentials of an embedded query: the exception goes to `system.query_log` and to the
# logs, where only the text of the query is masked. The client also receives the log of the server here.

password="q_secret_${CLICKHOUSE_DATABASE}"

echo "--- the exception does not have the password"
result=$($CLICKHOUSE_CLIENT --enable_q_dialect 1 --dialect q --log_comment "06038_${CLICKHOUSE_DATABASE}" \
    -q "f:{[x] .ch.sql \"SELECT dummy FROM remote('127.0.0.1', system.one, 'u', '${password}')\"}; f[1;2]" 2>&1)
echo "${result}" | grep -m1 -c 'NUMBER_OF_ARGUMENTS_DOESNT_MATCH'
echo "${result}" | grep -c "${password}"

$CLICKHOUSE_CLIENT -q "SYSTEM FLUSH LOGS query_log"

echo "--- the query log does not have the password"
$CLICKHOUSE_CLIENT -q "
    SELECT type, countIf(position(exception, 'NUMBER_OF_ARGUMENTS_DOESNT_MATCH') > 0), countIf(position(query, '${password}') > 0 OR position(exception, '${password}') > 0)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND log_comment = '06038_${CLICKHOUSE_DATABASE}'
    GROUP BY type
    ORDER BY type
"
