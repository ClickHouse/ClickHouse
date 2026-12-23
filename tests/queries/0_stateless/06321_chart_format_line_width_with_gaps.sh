#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The width of the lines in the `svg` output of the `Chart` format depends on the distance between their points
# (see `06315_chart_format_line_width_by_density`). A line is not drawn across a gap along X, and the gaps do not count
# for this distance: a wide gap does not make the pieces of the line less dense.

chart()
{
    $CLICKHOUSE_LOCAL --query "$1 FORMAT Chart SETTINGS chart_output = 'svg', chart_image_width = 800, chart_image_height = 300"
}

# The number of the pieces of the line and the width of the lines.
describe()
{
    local svg
    svg=$(chart "$1")
    echo "pieces $(grep -c '<polyline ' <<< "$svg"), width $(grep -oE '\.line\{fill:none;stroke-width:[0-9.]+' <<< "$svg" | cut -d: -f3)"
}

# Every tenth point is missing, and the points are far from each other.
echo "a sparse line with small gaps: $(describe "SELECT number AS x, number % 7 AS y FROM numbers(100) WHERE number % 10 != 5")"

# 200 points in a half of the width: the points of a piece are as far from each other as 350 points without the gaps.
echo "four pieces with the gaps as wide as the pieces: $(describe "SELECT number + intDiv(number, 50) * 50 AS x, number % 7 AS y FROM numbers(200)")"
echo "the same distance between the points without the gaps: $(describe "SELECT number AS x, number % 7 AS y FROM numbers(350)")"

# 480 points in a sixth of the width: there are about four points in a pixel of a piece, and less than one in a pixel of the plot.
echo "ten minutes of every hour of two days: $(describe "SELECT toDateTime('2026-01-01 00:00:00', 'UTC') + number * 60 AS t, number % 7 AS y FROM numbers(2880) WHERE number % 60 < 10")"
