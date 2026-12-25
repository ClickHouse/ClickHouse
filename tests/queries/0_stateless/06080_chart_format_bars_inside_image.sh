#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `Chart` format with more series of bars than the requested size has a place for. A bar is never thinner
# than half a pixel of an image or one cell of a text, and there is a gap between the bars of a group,
# so the chart is made larger for a group of bars to fit: no bar is drawn outside of it.

# Prints the size of the image, the number of the bars, whether all of them are inside of the image,
# and whether they are apart from each other.
function image()
{
    echo "-- $1"
    shift
    $CLICKHOUSE_CLIENT --format Chart --chart_output svg "$@" | python3 -c "
import re
import sys
import xml.etree.ElementTree as ET

root = ET.fromstring(sys.stdin.buffer.read())
width, height = float(root.get('width')), float(root.get('height'))

boxes = []
for element in root.iter():
    if not element.tag.endswith('}path') or 'bar' not in (element.get('class') or '').split():
        continue
    # The outline of a bar is made of the commands M, H, V, Q and Z with absolute coordinates.
    xs, ys = [], []
    for command, arguments in re.findall(r'([MHVQZ])([^MHVQZ]*)', element.get('d')):
        numbers = [float(number) for number in re.findall(r'-?[0-9.]+(?:e-?[0-9]+)?', arguments)]
        if command == 'H':
            xs += numbers
        elif command == 'V':
            ys += numbers
        else:
            xs += numbers[0::2]
            ys += numbers[1::2]
    boxes.append((min(xs), min(ys), max(xs), max(ys)))

inside = all(0 <= left and right <= width and 0 <= top and bottom <= height for left, top, right, bottom in boxes)
apart = not any(
    a[0] < b[2] and b[0] < a[2] and a[1] < b[3] and b[1] < a[3]
    for i, a in enumerate(boxes) for b in boxes[i + 1:])
print('image: %gx%g | bars: %d | inside of the image: %s | apart: %s' % (width, height, len(boxes), inside, apart))
"
}

function text()
{
    echo "-- $1"
    shift
    $CLICKHOUSE_CLIENT --format Chart --chart_output unicode --output_format_pretty_color 0 "$@"
}

image 'the bars of a category: 20 series, height 100' --chart_image_height 100 --query "
    SELECT 'category' AS x, concat('monthly_report_series_', toString(number)) AS series, number + 1 AS value FROM numbers(20)"
image 'the same with a place for them' --chart_image_height 400 --query "
    SELECT 'category' AS x, concat('monthly_report_series_', toString(number)) AS series, number + 1 AS value FROM numbers(20)"
image 'two categories of 20 series, height 100' --chart_image_height 100 --query "
    SELECT ['a', 'b'][number % 2 + 1] AS x, toString(intDiv(number, 2)) AS series, number + 1 AS value FROM numbers(40)"
image 'the smallest image' --chart_image_width 100 --chart_image_height 60 --query "
    SELECT 'category' AS x, toString(number) AS series, number + 1 AS value FROM numbers(30)"

image 'vertical bars: 40 series of one X, width 100' --chart_type bar --chart_image_width 100 --query "
    SELECT 0 AS x, toString(number) AS series, number + 1 AS value FROM numbers(40)"
image 'of both signs' --chart_type bar --chart_image_width 100 --query "
    SELECT 0 AS x, toString(number) AS series, toInt64(number) - 20 AS value FROM numbers(40)"
image 'the same with a place for them' --chart_type bar --chart_image_width 400 --query "
    SELECT 0 AS x, toString(number) AS series, number + 1 AS value FROM numbers(40)"
image 'three series of four X' --chart_type bar --query "
    SELECT number % 4 AS x, toString(intDiv(number, 4)) AS series, number + 1 AS value FROM numbers(12)"
# The image is as wide as one group needs. The groups of the other X overlap it, like the bars of one series
# that are too many for an image do, but the groups at the sides are not outside of the image.
image 'vertical bars: 40 series of three X, width 100' --chart_type bar --chart_image_width 100 --query "
    SELECT number % 3 AS x, toString(intDiv(number, 3)) AS series, number + 1 AS value FROM numbers(120)"

text 'vertical bars in a text: 24 series of one X, width 20' --chart_type bar --chart_text_width 20 --chart_text_height 8 --query "
    SELECT 0 AS x, toString(number) AS series, number + 1 AS value FROM numbers(24)"
text 'the bars of a category in a text: 12 series, height 5' --chart_text_width 30 --chart_text_height 5 --query "
    SELECT 'c' AS x, toString(number) AS series, number + 1 AS value FROM numbers(12)"
