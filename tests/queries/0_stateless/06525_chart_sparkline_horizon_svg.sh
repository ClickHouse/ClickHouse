#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Show just the row labels, marks and tooltips, after parsing the picture as XML.
chart()
{
    $CLICKHOUSE_LOCAL --chart_output svg --chart_image_width 240 --chart_type "$1" --query "$2 FORMAT Chart" | python3 -c '
import sys
import xml.etree.ElementTree as ET

root = ET.fromstring(sys.stdin.buffer.read())
for element in root.iter():
    name = element.get("class", "")
    if name.startswith("k"):
        print(name, element.text)
    elif " m" in name and not name.startswith("hit"):
        print(name, element.get("points") or element.get("d") or (element.get("cx") + "," + element.get("cy")))
    elif element.tag.endswith("}title"):
        print(element.text.replace("\n", " "))
'
}

# The ends of a segment in different bands and on opposite sides of zero.
# The edges of the bands must be crossed at intermediate X positions.
chart horizon "SELECT * FROM values('x Int8, y Int8', (6, -3), (0, 3))"

# A gap followed by an isolated observation, then another gap. The labels need XML escaping.
for kind in sparkline horizon
do
    chart "$kind" "SELECT number AS x, 'a&b' AS name, number + 1 AS y FROM numbers(8) WHERE number NOT IN (3, 5)"
done
