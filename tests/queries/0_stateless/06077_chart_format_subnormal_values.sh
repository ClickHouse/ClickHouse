#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `Chart` format with nothing but subnormal numbers (less than 2.2e-308 by magnitude): the range of the values
# is so small that the length of a unit of it is infinite. Every coordinate of the chart is still a finite number.
# The bars of categories have no axis, so they show such values. The axes have no step below 1e-300,
# so the other charts show them at zero.

# Checks that the image is well-formed XML and that there is no NaN and no infinity in its attributes.
function image()
{
    $CLICKHOUSE_CLIENT --format Chart --chart_output svg "$@" | python3 -c "
import re
import sys
import xml.etree.ElementTree as ET

root = ET.fromstring(sys.stdin.buffer.read())
bad = [value for element in root.iter() for name, value in element.attrib.items() if name != 'class' and re.search('nan|inf', value, re.I)]
print('image: elements:', sum(1 for _ in root.iter()) > 5, '| not finite:', bad[:3])
"
}

function chart()
{
    echo "-- $1"
    shift
    image "$@"
    $CLICKHOUSE_CLIENT --format Chart --chart_output unicode --output_format_pretty_color 0 --chart_text_width 40 --chart_text_height 8 "$@"
}

# The numbers are made of their bits: how a text of such a number is parsed depends on the settings.
TINY="reinterpretAsFloat64(toUInt64(20240225330731))" # 1e-310
SMALLEST="reinterpretAsFloat64(toUInt64(1))" # 5e-324

chart 'a bar of a category' --query "SELECT 'a' AS category, $TINY AS value"
chart 'a bar of the smallest number' --query "SELECT 'a' AS category, $SMALLEST AS value"
chart 'a bar of a negative number' --query "SELECT 'a' AS category, -$TINY AS value"
chart 'bars of both signs' --query "
    SELECT arrayJoin(['a', 'b', 'c']) AS category, [1, 2, -1][indexOf(['a', 'b', 'c'], category)] * $TINY AS value"
chart 'two series of bars' --query "
    SELECT arrayJoin(['a', 'b']) AS category, $TINY AS first, 3 * $TINY * (category = 'b') AS second"
chart 'vertical bars' --chart_type bar --query "SELECT number AS x, (toInt64(number) - 1) * $TINY AS y FROM numbers(3)"
chart 'a line' --chart_type line --query "SELECT number * $TINY AS x, number * $TINY AS y FROM numbers(3)"
chart 'a scatter plot' --chart_type scatter --query "SELECT number * $TINY AS x, (toInt64(number) - 1) * $TINY AS y FROM numbers(3)"
chart 'a heatmap of numbers' --chart_type heatmap --query "SELECT number * $TINY AS x, number * $TINY AS y FROM numbers(3)"
chart 'a heatmap of categories with values' --chart_type heatmap --query "SELECT number AS x, 'c' AS category, $SMALLEST AS value FROM numbers(3)"
