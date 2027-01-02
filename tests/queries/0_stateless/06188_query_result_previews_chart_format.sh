#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Real-time previews of the query result (the `query_result_previews` setting) with `FORMAT Chart`:
# every `preview` packet of a framing format is a complete chart of the intermediate result - an
# image, or a text with `chart_output = 'unicode'` - so a client that shows the last one has a
# chart that is redrawn while the query runs (the Web UI does so). The number of previews depends
# on timing and scheduling, so only invariants are asserted, as in
# `05037_query_result_previews_framing`.

URL="${CLICKHOUSE_URL}&http_wait_end_of_query=0&http_response_buffer_size=0&output_format_parallel_formatting=0"
PREVIEWS="&query_result_previews=1&query_result_previews_min_interval_ms=0"
# Pin the settings that determine the number of source blocks, so that enough blocks are consumed
# by the aggregation to emit previews regardless of the settings randomization in CI.
BLOCKS="&max_block_size=65536&max_threads=4&group_by_two_level_threshold=100000000&group_by_two_level_threshold_bytes=1000000000"
BLOCKS="${BLOCKS}&max_bytes_before_external_group_by=0&max_bytes_ratio_before_external_group_by=0&enable_adaptive_aggregator=0"
QUERY="SELECT intDiv(number, 250000) AS k, count() AS c FROM numbers(1000000) GROUP BY k ORDER BY k FORMAT Chart"

run_framed()
{
    ${CLICKHOUSE_CURL} -sS "${URL}${BLOCKS}$1" -d "${2:-${QUERY}}"
}

# Reads the packets of a framing format with base64 payloads and checks the charts of the previews
# with the function `check(document)`, which is defined by the code in the first argument.
check_previews()
{
    python3 -c "
import base64, json, re, sys
$1
previews = 0
data = False
ok = True
order = True
for line in sys.stdin:
    packet = json.loads(line)
    if packet.get('packet') == 'data':
        data = True
    if packet.get('packet') != 'preview':
        continue
    previews += 1
    order = order and not data
    ok = ok and check(base64.b64decode(packet['data']).decode())
print('has previews' if previews else 'no previews')
print('every preview is a complete chart of the intermediate result' if ok else 'a wrong chart in a preview')
print('no preview follows the result' if order else 'a preview after the result')
"
}

# The concatenated payloads of the result itself.
result_document()
{
    python3 -c "
import base64, json, sys
print(b''.join(base64.b64decode(packet['data']) for packet in map(json.loads, sys.stdin) if packet.get('packet') == 'data').decode(), end='')
"
}

echo '--- an image: every preview is a complete SVG document'
# A point of the chart has a tooltip with its values, so the chart of a preview is checked to be of
# the intermediate result: from one to four keys, each with a count that the result does not exceed.
IMAGE=$(run_framed "${PREVIEWS}&framing_output_format=JSONEachPacketBase64")
echo "${IMAGE}" | check_previews "
def check(document):
    points = re.findall(r'<title>(\d+): (\d+)</title>', document)
    return (document.startswith('<svg ') and document.endswith('</svg>\n') and document.count('<svg') == 1
        and 1 <= len(points) <= 4 and all(0 < int(count) <= 250000 for _, count in points))
"
echo "${IMAGE}" | result_document | grep -o -E '<title>[0-9]+: [0-9]+</title>'

echo '--- the result is identical with and without previews'
WITHOUT_PREVIEWS=$(run_framed "&framing_output_format=JSONEachPacketBase64" | result_document)
if [ "$(echo "${IMAGE}" | result_document)" == "${WITHOUT_PREVIEWS}" ]; then echo "identical"; else echo "differ"; fi

echo '--- a text: every preview is a complete chart of the requested size'
# The name of the value is the first line, the horizontal axis with its ticks and its name are the
# last three, and the line of the series is drawn with Braille patterns.
TEXT=$(run_framed "${PREVIEWS}&framing_output_format=JSONEachPacketBase64&chart_output=unicode&chart_text_width=40&chart_text_height=8")
echo "${TEXT}" | check_previews "
def check(document):
    lines = document.rstrip('\n').split('\n')
    return (lines[0] == 'c' and lines[-1].strip() == 'k' and lines[-3].lstrip().startswith('└')
        and len(lines) <= 8 and all(len(line) <= 40 for line in lines)
        and any(0x2801 <= ord(char) <= 0x28FF for char in document))
"
echo "${TEXT}" | result_document

echo '--- an empty intermediate result is a chart without data, not an empty packet'
# Every preview replaces the previous one, so the chart of an intermediate result that `HAVING`
# has emptied must arrive as a chart of its own.
HAVING_QUERY="SELECT intDiv(number, 250000) AS k, count() AS c FROM numbers(1000000) GROUP BY k HAVING c > 1000000 ORDER BY k FORMAT Chart"
run_framed "${PREVIEWS}&framing_output_format=JSONEachPacketBase64&chart_output=unicode" "${HAVING_QUERY}" | check_previews "
def check(document):
    return document == 'c\nNo data\n'
"

echo '--- without a framing format the output is only the chart of the result'
PLAIN_WITH=$(run_framed "${PREVIEWS}")
PLAIN_WITHOUT=$(run_framed "")
if [ "${PLAIN_WITH}" == "${PLAIN_WITHOUT}" ] && [ "$(echo "${PLAIN_WITH}" | grep -c '<svg')" -eq 1 ]; then echo "identical"; else echo "differ"; fi
