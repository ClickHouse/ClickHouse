#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An `INSERT ... SELECT` on the async insert queue route that fails in the SELECT logs the processors of the SELECT.

${CLICKHOUSE_CLIENT} -q "CREATE TABLE t (n UInt64) ENGINE = MergeTree ORDER BY n"

QUERY_ID="${CLICKHOUSE_DATABASE}_failure"
${CLICKHOUSE_CLIENT} --query_id "$QUERY_ID" -q "
    INSERT INTO t SELECT number + throwIf(number = 2, 'test exception') FROM numbers(3)
    SETTINGS async_insert = 1, async_insert_select_as_async_insert = 1, log_processors_profiles = 1
" 2>&1 | grep -o "FUNCTION_THROW_IF_VALUE_IS_NON_ZERO" | head -1

${CLICKHOUSE_CLIENT} -q "
    SYSTEM FLUSH LOGS processors_profile_log;
    SELECT countIf(name = 'ExpressionTransform' AND exception_code = 395) > 0
    FROM system.processors_profile_log
    WHERE event_date >= yesterday() AND query_id = '$QUERY_ID'
"
