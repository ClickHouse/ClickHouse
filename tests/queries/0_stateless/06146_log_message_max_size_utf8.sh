#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A log message that is cut must stay valid UTF-8, and must not be longer than `logger.max_message_size` (1 MiB by default).
# Try several lengths of the prefix, so that the cut is at every offset of a 3 bytes character.
for i in 0 1 2; do
    query_id="${CLICKHOUSE_DATABASE}_utf8_$i"
    {
        echo -n "SELECT 1 /* "
        head -c "$i" /dev/zero | tr '\0' 'a'
        for _ in $(seq 1 400); do printf '€%.0s' $(seq 1 1000); done
        echo " */"
    } | ${CLICKHOUSE_CLIENT} --query_id "$query_id" --max_query_size 10000000 --log_queries_cut_to_length 10000000 > /dev/null
done

${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS text_log"

${CLICKHOUSE_CLIENT} -q "
    SELECT count(), min(isValidUTF8(message)), max(length(message)) <= 1048576
    FROM system.text_log
    WHERE event_date >= yesterday() AND event_time >= now() - 600 AND query_id LIKE '${CLICKHOUSE_DATABASE}_utf8_%' AND logger_name = 'executeQuery' AND length(message) > 500000"
