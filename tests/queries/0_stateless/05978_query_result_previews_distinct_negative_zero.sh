#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Query result previews of `SELECT DISTINCT` treat `-0.` and `0.` as one value, as the final result does.

URL="${CLICKHOUSE_URL}&http_wait_end_of_query=0&http_response_buffer_size=0&output_format_parallel_formatting=0"
SETTINGS="&max_threads=1&max_block_size=65536&query_result_previews=1&query_result_previews_min_interval_ms=0"
SETTINGS+="&group_by_two_level_threshold=0&group_by_two_level_threshold_bytes=0"
SETTINGS+="&max_bytes_before_external_distinct=0&max_bytes_ratio_before_external_distinct=0&allow_parallel_distinct=0"
QUERY="SELECT DISTINCT reinterpretAsFloat64(bitShiftLeft(toUInt64(k), 63)) AS z
FROM (SELECT number % 2 AS k, count() AS c FROM numbers(131072) GROUP BY k HAVING c > 0)"

RESPONSE=$(${CLICKHOUSE_CURL} -sS "${URL}${SETTINGS}&framing_output_format=JSONEachPacketString" -d "${QUERY} FORMAT JSONCompactEachRow")
echo "${RESPONSE}" | grep '"packet":"preview"' | python3 -c "
import json, sys
num_previews = 0
for line in sys.stdin:
    num_previews += 1
    rows = json.loads(line)['data'].rstrip('\n').split('\n')
    if len(rows) != 1:
        print('unexpected preview:', rows)
print('ok' if num_previews > 0 else 'no previews')
"
echo "${RESPONSE}" | grep '"packet":"data"'
