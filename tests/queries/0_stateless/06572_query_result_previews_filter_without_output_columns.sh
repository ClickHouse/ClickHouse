#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A filter whose output has no columns (the filter column is removed and nothing else is needed above it)
# still delivers the query result previews: with their rows when they pass the filter, and empty when
# they do not, so that an empty preview replaces the previous one instead of leaving it on the screen.

URL="${CLICKHOUSE_URL}&http_wait_end_of_query=0&http_response_buffer_size=0&output_format_parallel_formatting=0"
URL="${URL}&framing_output_format=JSONEachPacketString&query_result_previews=1&query_result_previews_min_interval_ms=0"
URL="${URL}&max_threads=1&max_block_size=65536&max_bytes_before_external_group_by=0&max_bytes_ratio_before_external_group_by=0"

# The previews of `count` are 65536, 131072, 196608, 262144: the first three pass the filter, the last one does not.
${CLICKHOUSE_CURL} -sS "${URL}" -d "SELECT 1 FROM (SELECT count() AS c FROM numbers(262144)) WHERE c < 200000 FORMAT JSONCompactEachRow" | python3 -c "
import json, sys
for line in sys.stdin:
    packet = json.loads(line)
    if packet.get('packet') in ('preview', 'data', 'exception'):
        print(packet['packet'], json.dumps(packet.get('data', packet)))
"
