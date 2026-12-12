#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The caption of the `Chart` format in a chart that is too narrow for it: the title, the name of the single series
# of a heatmap and the key of its colors. The key has a fixed width, and the largest value at its end is written in full.
# The name before the key is shortened, but not below eight characters, and if that is not enough, the chart gets wider.
# Nothing is outside of the image, and no number is cut in a text: a number that is cut is another number.

# Prints the size of the image, the texts of its caption, and whether the key and all the texts are inside of the image.
function image()
{
    echo "-- $1"
    shift
    $CLICKHOUSE_CLIENT --format Chart --chart_output svg "$@" | python3 -c "
import re
import sys
import xml.etree.ElementTree as ET

root = ET.fromstring(sys.stdin.buffer.read())
width = float(root.get('width'))
right = 0
caption = []
for element in root.iter():
    kind = element.tag.split('}')[-1]
    if kind == 'g' and element.get('class') == 'ramp':
        # The key is made of rectangles: M x y h width v height h -width z.
        for path in element:
            x, step = re.match(r'M([0-9.]+) [0-9.]+h([0-9.]+)', path.get('d')).groups()
            right = max(right, float(x) + float(step))
    elif kind == 'text':
        # A character of a text is about 7 pixels wide, and the font of the title is larger.
        text = ''.join(element.itertext())
        size = len(text) * 7 * (14 / 12 if element.get('class') == 'title' else 1)
        anchor = element.get('text-anchor', 'start')
        right = max(right, float(element.get('x')) + size * {'start': 1, 'middle': 0.5, 'end': 0}[anchor])
        # The caption is at the top of the image.
        if anchor == 'start' and float(element.get('y')) < 50:
            caption.append(text)
print('image: %gx%s | inside of the image: %s | caption: %s' % (width, root.get('height'), right <= width, ' | '.join(caption)))
"
}

function text()
{
    echo "-- $1"
    shift
    $CLICKHOUSE_CLIENT --format Chart --chart_output unicode "$@" | sed 's/\x1b\[[0-9;]*m//g'
}

LONG_NAME="SELECT number AS x, number * 1e9 AS a_long_name_of_the_value_column FROM numbers(50)"
TITLE='A title of the chart that is much longer than the chart is wide and that has to be cut somewhere'

image 'a heatmap in the smallest image' --chart_type heatmap --chart_image_width 100 --chart_image_height 60 \
    --query "SELECT number AS x FROM numbers(2)"
image 'a long name and a large value' --chart_type heatmap --chart_value a_long_name_of_the_value_column --chart_image_width 100 --query "$LONG_NAME"
image 'more place: the chart is not wider, the name is shortened' \
    --chart_type heatmap --chart_value a_long_name_of_the_value_column --chart_image_width 300 --query "$LONG_NAME"
image 'enough place' --chart_type heatmap --chart_value a_long_name_of_the_value_column --chart_image_width 500 --query "$LONG_NAME"
image 'a very large value' --chart_type heatmap --chart_value v --chart_image_width 100 \
    --query "SELECT number AS x, number * 1.2345678e200 AS v FROM numbers(50)"
image 'a title above the key' --chart_type heatmap --chart_title "$TITLE" --chart_image_width 100 --query "SELECT number AS x FROM numbers(2)"
image 'a title of a line chart' --chart_title "$TITLE" --chart_image_width 100 --query "SELECT number AS x, number AS y FROM numbers(3)"
image 'a title in a wider image' --chart_title "$TITLE" --chart_image_width 300 --query "SELECT number AS x, number AS y FROM numbers(3)"

text 'a heatmap in the narrowest text' --output_format_pretty_color 0 --chart_type heatmap --chart_value a_long_name_of_the_value_column \
    --chart_text_width 20 --chart_text_height 5 --query "$LONG_NAME"
text 'more place: the text is not wider, the name is shortened' --output_format_pretty_color 0 --chart_type heatmap \
    --chart_value a_long_name_of_the_value_column --chart_text_width 40 --chart_text_height 5 --query "$LONG_NAME"
text 'with colors, the key is longer (the colors are removed here)' --output_format_pretty_color 1 --chart_type heatmap \
    --chart_value a_long_name_of_the_value_column --chart_text_width 20 --chart_text_height 5 --query "$LONG_NAME"
