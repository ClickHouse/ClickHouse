#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A query with a syntax error is logged with its text, with the secrets hidden, when `max_query_size` is 0 (unlimited).
# Sent over HTTP: clickhouse-client does not send a query that it cannot parse.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&max_query_size=0&query_id=${CLICKHOUSE_TEST_UNIQUE_NAME}" \
    --data-binary "SELCT 1 FROM mysql('h:3306', 'db', 't', 'u', 'qwerty_06191')" | grep -o 'SYNTAX_ERROR'

# A query gets to the logs after the response to it is sent, so the logs are flushed until it is there.
for _ in {1..120}; do
    ${CLICKHOUSE_CLIENT} --query "SYSTEM FLUSH LOGS query_log"
    logged=$(${CLICKHOUSE_CLIENT} --query "
        SELECT count() FROM system.query_log
        WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}'")
    [ "$logged" -ge 1 ] && break
    sleep 0.5
done

${CLICKHOUSE_CLIENT} --query "
    SELECT type, query
    FROM system.query_log
    WHERE current_database = currentDatabase() AND event_date >= yesterday() AND query_id = '${CLICKHOUSE_TEST_UNIQUE_NAME}'"

# The `log_comment` of a query is in the server log line of the query when `max_query_size` is 0 as well.
${CLICKHOUSE_CLIENT} --max_query_size 0 --send_logs_level debug --query "SELECT 1 FORMAT Null" 2>&1 \
    | grep -q -E "executeQuery: \(from [^)]*\) \(comment: " && echo "comment is logged"
