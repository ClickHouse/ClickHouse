#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A query whose parameter is not set is logged with its secret arguments hidden, like any other query.

QUERY="SELECT * FROM remote('127.0.0.1', system, one, 'default', 'SECRET_06188_PARAM') WHERE dummy = {p:UInt8}"

out=$(${CLICKHOUSE_CLIENT} --send_logs_level=error --query "$QUERY" 2>&1)
echo "$out" | grep -c "UNKNOWN_QUERY_PARAMETER.*in query: .*\[HIDDEN\]"
echo "$out" | grep -c "SECRET_06188_PARAM"

${CLICKHOUSE_CLIENT} --query "
    SYSTEM FLUSH LOGS query_log;
    SELECT countIf(query LIKE '%[HIDDEN]%'), countIf(query LIKE '%SECRET\_06188\_PARAM%')
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday()
        AND type = 'ExceptionBeforeStart' AND exception_code = 456"
