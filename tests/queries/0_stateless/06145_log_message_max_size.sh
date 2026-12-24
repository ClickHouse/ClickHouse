#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The Debug log line of `executeQuery` contains the query text. Make it much larger than the limit of a log message.
query_id="06145_log_message_max_size_${CLICKHOUSE_DATABASE}"

{
    echo -n "SELECT 1 /* "
    head -c 3000000 /dev/zero | tr '\0' 'a'
    echo " */"
} | ${CLICKHOUSE_CLIENT} --query_id "$query_id" --max_query_size 10000000 --log_queries_cut_to_length 10000000 > /dev/null

${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS text_log"

# A message is cut to `logger.max_message_size` (1 MiB by default), and the cut is visible in the text.
${CLICKHOUSE_CLIENT} -q "
    SELECT
        count() > 0,
        max(length(message)) <= 1048576,
        countIf(message LIKE '%truncated%') > 0
    FROM system.text_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id = '$query_id' AND logger_name = 'executeQuery' AND length(message) > 500000"
