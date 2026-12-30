#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The width of the lines in the `svg` output of the `Chart` format depends on the distance between their points:
# 2 pixels if the points are at least 4 pixels apart, 1 pixel if there is a point in every pixel or more, and between them
# by the logarithm of the distance. The densest line determines the width of all of them.

width()
{
    $CLICKHOUSE_LOCAL --query "$1 FORMAT Chart SETTINGS chart_output = 'svg', chart_image_width = 800, chart_image_height = 300" \
        | grep -oE '\.line\{fill:none;stroke-width:[0-9.]+' | cut -d: -f3
}

for points in 10 100 200 400 800 1000 100000
do
    echo "$points points: $(width "SELECT number AS x, number % 10 AS y FROM numbers($points)")"
done

echo "a sparse and a dense line: $(width "SELECT number AS x, number % 10 AS y, if(number % 100 = 0, number, NULL) AS z FROM numbers(1000)")"
