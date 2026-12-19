#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The Web UI (`programs/server/play.html`) does not show the picture of the `Chart` format as an image:
# it builds the picture out of elements of the page (`buildSVGPicture`), so that the tooltips and
# the hover styles of the picture work and scripts of the page can reach its bars, points and lines.
# The response is not trusted, so the page builds only what it knows: it has the list of the elements,
# of their attributes and of the CSS properties that the format writes. A picture with anything else
# is shown as an opaque image, as before.
#
# This test pins that the lists of the page cover what the format writes, for every kind of a chart,
# and that the lists have nothing that the format does not write. A change of the format
# (`src/Formats/ChartSVG.cpp`) that fails here needs the same change of the lists in the page.

PLAY_URL="${CLICKHOUSE_PORT_HTTP_PROTO}://${CLICKHOUSE_HOST}:${CLICKHOUSE_PORT_HTTP}/play"

dir="${CLICKHOUSE_TMP}/chart_interactive_picture_$$"
mkdir -p "$dir"

${CLICKHOUSE_CURL} -sS "${PLAY_URL}" > "$dir/play.html"

SETTINGS="chart_output = 'svg', chart_image_width = 400, chart_image_height = 300"

names=()
chart()
{
    names+=("$1")
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "$2 FORMAT Chart SETTINGS ${SETTINGS}${3:+, $3}" > "$dir/${#names[@]}.svg"
}

chart 'line' "SELECT number AS x, number * number AS y FROM numbers(5)"
chart 'lines with a title' "SELECT number AS x, number AS a, 10 - number AS b FROM numbers(5)" "chart_title = 'Two lines & <one> \"title\"'"
chart 'line over time' "SELECT toDateTime('2026-01-01 00:00:00', 'UTC') + number * 3600 AS t, number % 7 AS v FROM numbers(50)"
chart 'points' "SELECT number AS x, number % 7 AS y FROM numbers(20)" "chart_type = 'scatter'"
chart 'many points' "SELECT number AS x, number % 17 AS y, number % 3 AS s FROM numbers(500)" "chart_type = 'scatter', chart_series = 's'"
chart 'bars of categories' "SELECT concat('category ', toString(number)) AS c, number + 1 AS v FROM numbers(4)"
chart 'bars of numbers' "SELECT number AS x, number % 5 - 2 AS y FROM numbers(12)" "chart_type = 'bar'"
chart 'bars of series' "SELECT number % 4 AS x, number + 1 AS y, concat('s', toString(intDiv(number, 4))) AS s FROM numbers(8)" "chart_type = 'bar'"
chart 'heatmap' "SELECT number % 10 AS x, intDiv(number, 10) % 5 AS y FROM numbers(200)" "chart_type = 'heatmap'"
chart 'heatmap of a value' "SELECT number % 10 AS x, intDiv(number, 10) AS y, number AS v FROM numbers(50)" "chart_type = 'heatmap'"
chart 'heatmap of two series' "SELECT number % 10 AS x, intDiv(number, 10) % 5 AS y, number % 3 AS first, number % 2 AS second FROM numbers(200)" "chart_type = 'heatmap'"
chart 'heatmap stripe' "SELECT number % 10 AS x FROM numbers(100)" "chart_type = 'heatmap'"
chart 'heatmap of rows' "SELECT number % 10 AS x, concat('row ', toString(number % 3)) AS r FROM numbers(100)" "chart_type = 'heatmap'"

python3 - "$dir" "${names[@]}" <<'EOF'
import re
import sys
import xml.etree.ElementTree as ET

directory, names = sys.argv[1], sys.argv[2:]
page = open(directory + '/play.html', encoding='utf-8').read()

# The lists of the page, as they are written there.
block = re.search(r"const SVG_PICTURE_ELEMENTS = new Map\(Object\.entries\(\{\n(.*?)\n\}\)\);", page, re.S).group(1)
elements = {name: re.findall(r"'([^']+)'", attributes) for name, attributes in re.findall(r"^\s*(\w+): \[(.*)\],$", block, re.M)}
value_re = re.compile(re.search(r"const SVG_PICTURE_VALUE = /(.*)/;", page).group(1), re.ASCII)
property_source = re.search(r"const SVG_PICTURE_CSS_PROPERTY = /\^\((.*)\)\$/;", page).group(1)
property_re = re.compile('^(' + property_source + ')$')
max_depth = int(re.search(r"const SVG_PICTURE_MAX_DEPTH = (\d+);", page).group(1))

NAMESPACE = '{http://www.w3.org/2000/svg}'
used = set()
used_properties = set()


def check_style_sheet(text):
    rule_re = re.compile(r'([^{}@]+)\{([^{}]*)\}')
    dark_re = re.compile(r'@media \(prefers-color-scheme:dark\)\{((?:[^{}@]+\{[^{}]*\})*)\}')
    position = 0
    seen_dark = False
    while position < len(text):
        dark = dark_re.match(text, position)
        rule = rule_re.match(text, position)
        if dark:
            seen_dark = True
            rules = rule_re.findall(dark.group(1))
            position = dark.end()
        elif rule and not seen_dark:
            rules = [rule.groups()]
            position = rule.end()
        else:
            return 'a rule that the page does not take: ' + text[position:position + 40]
        for _, declarations in rules:
            for declaration in filter(None, declarations.split(';')):
                name, _, value = declaration.partition(':')
                # The page sees a shorthand as the properties that it sets.
                for longhand in (['font-size', 'font-family', 'line-height'] if name == 'font' else [name]):
                    if not property_re.match(longhand):
                        return 'the property ' + name
                    used_properties.add(longhand)
                if '(' in value or '\\' in value:
                    return 'the value of the property ' + name
    return None


def check_element(element, depth):
    if not element.tag.startswith(NAMESPACE):
        return 'the namespace of ' + element.tag
    name = element.tag[len(NAMESPACE):]
    if name not in elements or (name == 'svg') != (depth == 0) or depth > max_depth:
        return 'the element ' + name + ' at the depth ' + str(depth)
    used.add(name)
    for attribute, value in element.attrib.items():
        if attribute not in elements[name]:
            return 'the attribute ' + attribute + ' of ' + name
        if attribute != 'aria-label' and not value_re.match(value):
            return 'the value of the attribute ' + attribute + ' of ' + name + ': ' + value
        used.add(name + ' ' + attribute)
    has_text = name in ('text', 'title', 'style')
    if has_text and len(element):
        return 'an element inside of ' + name
    if (not has_text and (element.text or '').strip()) or (element.tail or '').strip():
        return 'a text outside of a text element, at ' + name
    if name == 'style':
        if depth != 1:
            return 'a style sheet that is not a child of the picture'
        return check_style_sheet(element.text or '')
    for child in element:
        problem = check_element(child, depth + 1)
        if problem:
            return problem
    return None


for index, name in enumerate(names):
    text = open(directory + '/' + str(index + 1) + '.svg', encoding='utf-8').read()
    problem = None if text.startswith('<svg') else 'it does not begin with the <svg> tag'
    problem = problem or check_element(ET.fromstring(text), 0)
    print(name + ': ' + ('the page builds it' if problem is None else 'the page does not know ' + problem))

known = [name for name in elements] + [name + ' ' + attribute for name, attributes in elements.items() for attribute in attributes]
print('what the page knows and no chart has: ' + (', '.join(item for item in known if item not in used) or 'nothing'))
unused_properties = [alternative for alternative in property_source.split('|') if not any(re.fullmatch(alternative, name) for name in used_properties)]
print('the properties that the page knows and no chart has: ' + (', '.join(unused_properties) or 'nothing'))
EOF

page="$(cat "$dir/play.html")"

echo '--- the page builds the picture of an SVG response, and shows an image only if it is not built'
echo "$page" | grep -o -F "const picture = is_vector ? buildSVGPicture(new TextDecoder().decode(bytes)) : null;" | head -n1

echo '--- the built picture keeps the size it is drawn for and its proportions as well'
echo "$page" | grep -o -E "svg\.style\.(width = [^;]*|maxWidth = '100%'|height = 'auto');" | sort -u

echo '--- the colors of the dark theme of the picture follow the theme of the page'
echo "$page" | grep -o -F "this._vectorImageRoot.adoptedStyleSheets = is_dark ? this._vectorImageStyleSheets : this._vectorImageStyleSheets.slice(0, 1);" | head -n1
echo "$page" | grep -c -F "el.applyThemeToImage();"

rm -rf "$dir"
