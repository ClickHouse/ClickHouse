#!/usr/bin/env bash

# The client disconnects while the first block of the result is formatted. Another thread notices it, when it writes
# the progress headers. The query must end: it used to spin in the compression of the HTTP response forever.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

URL="${CLICKHOUSE_URL}&enable_http_compression=1&send_progress_in_http_headers=1&http_headers_progress_interval_ms=1"
URL="${URL}&max_threads=4&output_format_parallel_formatting=0"
URL="${URL}&http_response_buffer_size=0&max_rows_to_read=0&max_execution_time=30"

# One small block that is formatted to 2 GB of text, and an endless source that reports progress meanwhile.
${CLICKHOUSE_CURL} -sS --max-time 0.5 -H 'Accept-Encoding: zstd' "${URL}&http_wait_end_of_query=0&query_id=${CLICKHOUSE_DATABASE}_format" -d "
    SELECT s, randomPrintableASCII(if(n = 1999, 4000000, 0))
    FROM (SELECT toLowCardinality(repeat('a', 1000000)) AS s) ARRAY JOIN range(2000) AS n
    UNION ALL
    SELECT toLowCardinality(''), '' FROM numbers_mt(1000000000000) WHERE sipHash64(number) = 1
    FORMAT TSV" >/dev/null 2>&1

# The exception is written by the output format after the whole result was discarded.
${CLICKHOUSE_CURL} -sS --max-time 0.5 -H 'Accept-Encoding: gzip' "${URL}&http_wait_end_of_query=1&http_write_exception_in_output_format=1&query_id=${CLICKHOUSE_DATABASE}_exception" -d "
    SELECT count() FROM numbers_mt(1000000000000) WHERE sipHash64(number) = 1 FORMAT JSON" >/dev/null 2>&1

for _ in {1..90}
do
    ${CLICKHOUSE_CLIENT} -q "SYSTEM FLUSH LOGS query_log"
    result=$(${CLICKHOUSE_CLIENT} -q "
        SELECT replaceOne(query_id, currentDatabase(), 'query'), type, errorCodeToName(exception_code)
        FROM system.query_log
        WHERE event_date >= yesterday() AND current_database = currentDatabase() AND type != 'QueryStart'
            AND query_id IN (currentDatabase() || '_format', currentDatabase() || '_exception')
        ORDER BY query_id")
    [ "$(wc -l <<< "$result")" -eq 2 ] && break
    sleep 1
done
echo "$result"
