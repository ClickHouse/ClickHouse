#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A log message longer than `logger.max_message_size` (1 MiB by default) is masked as a whole before it is cut.

# The text is a literal, because `logTrace` takes a constant string.
# A secret in the query of a long URL is in the kept tail, but the scheme of the URL is in the dropped middle.
{
    echo -n "SELECT logTrace('https://example.com/"
    head -c 1200000 /dev/zero | tr '\0' 'a'
    echo "?token=review_secret_123') FORMAT Null"
} | ${CLICKHOUSE_CLIENT} --query_id "${CLICKHOUSE_DATABASE}_url" --max_query_size 10000000

# Masking shrinks the text, so the cut must still keep valid UTF-8.
{
    echo -n "SELECT logTrace(' "
    for _ in $(seq 1 10000); do echo -n 'AccountKey=012345678901234567890123456789; '; done
    for _ in $(seq 1 500); do printf '€%.0s' $(seq 1 1000); done
    echo "') FORMAT Null"
} | ${CLICKHOUSE_CLIENT} --query_id "${CLICKHOUSE_DATABASE}_utf8" --max_query_size 10000000

${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS text_log"

${CLICKHOUSE_CLIENT} -q "
    SELECT
        query_id = '${CLICKHOUSE_DATABASE}_url' ? 'url' : 'utf8',
        count(),
        max(position(message, 'review_secret_123') > 0),
        max(position(message, '012345678901234567890123456789') > 0),
        min(isValidUTF8(message)),
        max(length(message)) <= 1048576,
        min(position(message, 'truncated') > 0)
    FROM system.text_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600
        AND query_id IN ('${CLICKHOUSE_DATABASE}_url', '${CLICKHOUSE_DATABASE}_utf8') AND logger_name = 'FunctionLogTrace'
    GROUP BY 1
    ORDER BY 1"
