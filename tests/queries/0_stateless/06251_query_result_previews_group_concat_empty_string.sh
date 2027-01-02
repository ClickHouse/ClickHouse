#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The snapshot of a query result preview copies the aggregate states through their serialization.
# It must use the newest serialization version: version 0 of `groupConcat` cannot tell a single
# empty string from no rows, so the preview lost the selected empty string.

URL="${CLICKHOUSE_URL}&http_wait_end_of_query=0&http_response_buffer_size=0&output_format_parallel_formatting=0"
URL="${URL}&framing_output_format=JSONEachPacketString&query_result_previews=1&query_result_previews_min_interval_ms=0"
# Pin the settings that determine the number of source blocks, so that enough blocks are consumed
# by the aggregation to emit previews regardless of the settings randomization in CI.
URL="${URL}&max_threads=1&max_block_size=65536&max_bytes_before_external_group_by=0&max_bytes_ratio_before_external_group_by=0"

# Every preview contains the same single empty string as the final result.
# Rows are compared after parsing, because the spacing of the JSON output may vary.
${CLICKHOUSE_CURL} -sS "${URL}" -d "
    SELECT hex(s), arrayReduce('groupConcatMerge(\\',\\')', [s, s])
    FROM
    (
        SELECT groupConcatStateIf(',')('', number = 0) AS s
        FROM numbers(1000000)
    )
    FORMAT JSONCompactEachRow" | python3 -c "
import json, sys
previews = 0
preview_rows = 0
wrong = []
data = ''
for line in sys.stdin:
    packet = json.loads(line)
    kind = packet.get('packet')
    if kind == 'preview':
        previews += 1
        rows = packet['data'].splitlines()
        preview_rows += len(rows)
        wrong += [row for row in rows if json.loads(row) != ['8000', ',']]
    elif kind == 'data':
        data += ''.join(json.dumps(json.loads(row), separators=(',', ':')) + '\\n' for row in packet['data'].splitlines())
    elif kind == 'exception':
        print(line, end='')
# Empty previews (clearing the previous one) are allowed, but at least one preview has to carry the row.
print('has previews' if previews and preview_rows else 'no previews with rows')
print('wrong previews:', wrong)
print(data, end='')
"
