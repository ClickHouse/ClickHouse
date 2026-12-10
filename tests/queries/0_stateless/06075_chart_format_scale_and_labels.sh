#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Corner cases of the `Chart` format:
# - a scale with values of both signs has a tick at zero, even in the smallest chart;
# - different values are different categories and series, even if they are shown as the same text;
# - a text with characters that XML does not allow gives a well-formed image.

function text()
{
    $CLICKHOUSE_CLIENT --format Chart --chart_output unicode --output_format_pretty_color 0 "$@"
}

# The texts, the tooltips and the horizontal positions of the points of the image. It fails if the image is not well-formed XML.
function image()
{
    $CLICKHOUSE_CLIENT --format Chart --chart_output svg "$@" | python3 -c "
import sys
import xml.etree.ElementTree as ET

def show(tag):
    values = [(element.text or '').encode('unicode_escape').decode() for element in root.iter() if element.tag.endswith('}' + tag)]
    if values:
        print(tag + ':', ' | '.join(values))

root = ET.fromstring(sys.stdin.buffer.read())
show('text')
show('title')
points = sorted({float(element.get('cx')) for element in root.iter() if element.tag.endswith('}circle')})
if points:
    print('x of the points:', ' '.join('%g' % x for x in points))
"
}

BOTH_SIGNS="SELECT number AS x, if(number = 0, -1, 1) AS y FROM numbers(2)"

echo '-- values of both signs in the smallest text: the scale has a tick at zero, and the chart is one line higher'
text --chart_text_width 40 --chart_text_height 5 --query "$BOTH_SIGNS"

echo '-- the same with a range that is much larger on one side'
text --chart_text_width 40 --chart_text_height 5 --query "SELECT number AS x, if(number = 0, -1000000, 3) AS y FROM numbers(2)"

echo '-- the same with bars'
text --chart_type bar --chart_text_width 20 --chart_text_height 5 --query "$BOTH_SIGNS"

echo '-- the horizontal axis of the smallest scatter plot: the points of -1 and 1 are at different places'
text --chart_type scatter --chart_text_width 20 --chart_text_height 5 --query "SELECT if(number = 0, -1, 1) AS x, number AS y FROM numbers(2)"
image --chart_type scatter --chart_image_width 100 --query "SELECT if(number = 0, -1, 1) AS x, number AS y FROM numbers(2)"

echo '-- different values with the same text: the rows of a heatmap'
SAME_TEXT_ROWS="SELECT * FROM values('x UInt8, category String, value UInt8', (0, 'a\n', 1), (0, 'a\t', 10), (0, 'a\n', 100))"
image --chart_type heatmap --query "$SAME_TEXT_ROWS"
text --chart_type heatmap --chart_text_width 30 --query "$SAME_TEXT_ROWS"

echo '-- the bars of categories: a line feed, a tab, and a zero width space that is not shown'
text --chart_text_width 40 --query "
    SELECT * FROM values('category String, value UInt8', ('a\n', 1), ('a\t', 10), ('b', 5), ('b\xE2\x80\x8B', 6))"

echo '-- the series of lines'
SAME_TEXT_SERIES="SELECT * FROM values('x UInt8, series String, value UInt8', (0, 'a\n', 1), (1, 'a\n', 2), (0, 'a\t', 10), (1, 'a\t', 20))"
image --query "$SAME_TEXT_SERIES"
text --chart_text_width 40 --chart_text_height 8 --query "$SAME_TEXT_SERIES"

echo '-- the series of bars'
text --chart_text_width 40 --query "
    SELECT * FROM values('category String, series String, value UInt8', ('c', 'a\n', 1), ('c', 'a\t', 10), ('d', 'a\n', 2), ('d', 'a\t', 20))"

echo '-- different values with the same text: the two times of the hour that is repeated when the clocks are set back'
SAME_TIME="SELECT 0 AS x, toDateTime(1792888200 + number * 3600, 'Europe/Berlin') AS category, number * 9 + 1 AS value FROM numbers(2)"
image --chart_type heatmap --query "$SAME_TIME"
text --chart_type heatmap --chart_text_width 40 --query "$SAME_TIME"

echo '-- the same times as the series of lines'
text --chart_series time --chart_text_width 50 --chart_text_height 8 --query "
    SELECT intDiv(number, 2) AS x, toDateTime(1792888200 + number % 2 * 3600, 'Europe/Berlin') AS time, number AS y FROM numbers(4)"

echo '-- different values of X with the same coordinate: two integers above 2^53 are two bars, their values are not added up'
image --chart_type bar --query "SELECT 9007199254740992 + number AS x, number * 9 + 1 AS y FROM numbers(2)"

echo '-- a tile of a heatmap whose value is tiny relative to another tile is still a tile'
TINY_SHARE="SELECT * FROM values('x UInt8, v Float64', (0, 1e-50), (1, 1), (2, 0))"
image --chart_type heatmap --chart_value v --query "$TINY_SHARE"
text --chart_type heatmap --chart_value v --chart_text_width 30 --query "$TINY_SHARE"

echo '-- characters that are not text: the last two code points of a plane, U+FDD0, and a surrogate'
NOT_TEXT="SELECT arrayJoin(['\xEF\xBF\xBF', '\xEF\xBF\xBE', 'a\xEF\xB7\x90b', '\xF0\x9F\xBF\xBF', '\xF4\x8F\xBF\xBE', 'c\xED\xA0\x80d']) AS category, 1 AS value"
image --query "$NOT_TEXT"
text --chart_text_width 30 --query "$NOT_TEXT"

echo '-- the same in the title, in the names of the columns and of the series'
image --chart_title $'title \xEF\xBF\xBF' --query "SELECT number AS \`x\xEF\xBF\xBE\`, 'series \xEF\xBF\xBF' AS series, number AS \`y\xEF\xBF\xBF\` FROM numbers(2)"
