#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `svg` output of the `Chart` format is a well-formed XML document with nothing but drawing elements for any data,
# and its size is limited by the size of the image rather than by the number of rows.

function check()
{
    local max_size=$1
    shift
    $CLICKHOUSE_CLIENT --format Chart --chart_output svg "$@" | python3 -c "
import sys
import xml.etree.ElementTree as ET

data = sys.stdin.buffer.read()
root = ET.fromstring(data)
tags = sorted({element.tag.split('}')[1] for element in root.iter()})
print(' '.join(tags), '| tooltips:', sum(1 for element in root.iter() if element.tag.endswith('}title')) > 0, '| size is in the limit:', len(data) < $max_size)
"
}

echo "-- markup, quotes and CDATA ends in every text"
check 10000 --chart_title $'</title><script>alert(1)</script> ]]> <!-- &amp; \' "' --query "
    SELECT '<script>alert(1)</script> ]]> <!-- &lt; \' \"' AS \`<b onload=\"alert(1)\">\`, 1 AS \`</text><script>alert(1)</script>\`, 2 AS \`]]>&\`"

echo "-- control characters and invalid UTF-8"
check 10000 --query "SELECT arrayJoin(['a\0b', 'c\x01\x1Fd', 'e\nf\rg', '\xFF\xFE', '\xE2\x80', 'h\xE2\x80\xA8i\xE2\x80\xAEj']) AS name, 1 AS value"
check 10000 --query "SELECT number AS x, 'series \0\x7F\xC3' AS name, number AS y FROM numbers(3)"

echo "-- numbers at the limits of the floating point type"
EXTREME="SELECT arrayJoin([-1.7e308, -1e300, 0, 5e-324, 1e-323, 1e300, 1.0000000000000002e300, 1.7e308]) AS x, x AS y"
for type in line bar scatter
do
    check 10000 --chart_type $type --query "$EXTREME"
    $CLICKHOUSE_CLIENT --format Chart --chart_output unicode --chart_text_width 40 --chart_text_height 10 --chart_type $type --query "$EXTREME" | wc -l
done
check 10000 --query "SELECT toString(x) AS name, arrayJoin([-1e300, 5e-324, 1e300]) AS x"

echo "-- a million points on a line"
check 100000 --query "SELECT number AS x, cityHash64(number) % 1000 AS y FROM numbers(1000000)"

echo "-- a million points in a scatter plot"
check 5000000 --chart_type scatter --query "SELECT cityHash64(number) % 100000 AS x, cityHash64(number, 1) % 100000 AS y FROM numbers(1000000)"

echo "-- the maximum number of bars"
check 2000000 --chart_type bar --query "SELECT number AS x, number % 100 AS y FROM numbers(10000)"
check 5000000 --query "SELECT toString(number) AS x, number % 100 AS y FROM numbers(10000)"

echo "-- the content type over HTTP"
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}" -d "SELECT number AS x, number AS y FROM numbers(3) FORMAT Chart" | grep -i '^content-type' | tr -d '\r'
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}&chart_output=unicode" -d "SELECT number AS x, number AS y FROM numbers(3) FORMAT Chart" | grep -i '^content-type' | tr -d '\r'
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}" -d "SELECT number AS x, number AS y FROM numbers(3) FORMAT Chart SETTINGS chart_output = 'unicode'" | grep -i '^content-type' | tr -d '\r'

echo "-- the content type of other formats follows the settings as well"
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}&output_format_json_array_of_rows=1" -d "SELECT 1 FORMAT JSONEachRow" | grep -i '^content-type' | tr -d '\r'
${CLICKHOUSE_CURL} -sS -D - -o /dev/null "${CLICKHOUSE_URL}" -d "SELECT 1 FORMAT JSONEachRow" | grep -i '^content-type' | tr -d '\r'

echo "-- a query that fails in the middle gives an error instead of a chart of a part of the result"
failing_query="SELECT number AS x, throwIf(number = 50000) AS y FROM numbers(100000) FORMAT Chart"
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&max_block_size=1000&http_wait_end_of_query=0" -d "$failing_query" | grep -c -F '<svg'
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&max_block_size=1000&http_wait_end_of_query=0" -d "$failing_query" | grep -o -F 'FUNCTION_THROW_IF_VALUE_IS_NON_ZERO' | head -1

for tool in "$CLICKHOUSE_CLIENT" "$CLICKHOUSE_LOCAL"
do
    if output=$($tool --chart_output svg --max_block_size 1000 --max_threads 1 --query "$failing_query" 2>&1); then
        echo "Expected the query to fail"
        exit 1
    fi
    grep -oE '<svg|FUNCTION_THROW_IF_VALUE_IS_NON_ZERO' <<< "$output" | sort -u
done

echo "-- the format is chosen by the extension of the output file"
OUT="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.svg"
rm -f "$OUT"
$CLICKHOUSE_LOCAL --query "SELECT number AS x, number AS y FROM numbers(3) INTO OUTFILE '$OUT'"
head -c 4 "$OUT"
echo
rm -f "$OUT"
