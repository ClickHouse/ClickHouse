#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The request body of `url` is passed as `body(...)`. The spelling `body = '...'` is rejected, and the payload, which
# may contain secrets, must not be shown: neither in the error message, nor in the formatted query, nor in `system.query_log`.
query_id="${CLICKHOUSE_DATABASE}_url_body_key_value_${RANDOM}${RANDOM}"

for query in \
    "SELECT * FROM url('http://127.0.0.1:1/', body = '{\"token\":\"body-secret-marker\"}')" \
    "SELECT * FROM url('http://127.0.0.1:1/', JSONEachRow, 'x String', body = concat('body-secret-marker', missing_column))" \
    "CREATE TABLE ${CLICKHOUSE_DATABASE}.t_url_body (x String) ENGINE = URL('http://127.0.0.1:1/', body = 'body-secret-marker')"
do
    error=$($CLICKHOUSE_CLIENT --query_id "${query_id}" --query "${query}" 2>&1)
    echo "$error" | grep -q 'BAD_ARGUMENTS' && echo "error code ok"
    echo "$error" | grep -q 'body-secret-marker' && echo "secret leaked to the client"
    $CLICKHOUSE_FORMAT --oneline --query "${query}" | grep -q 'body-secret-marker' && echo "secret leaked to the formatted query"
done

$CLICKHOUSE_CLIENT --query "SYSTEM FLUSH LOGS query_log"
$CLICKHOUSE_CLIENT --query "
    SELECT count(), countIf(position(exception, 'body-secret-marker') > 0), countIf(position(query, 'body-secret-marker') > 0)
    FROM system.query_log
    WHERE current_database = currentDatabase() AND query_id = '${query_id}' AND event_date >= yesterday()"
