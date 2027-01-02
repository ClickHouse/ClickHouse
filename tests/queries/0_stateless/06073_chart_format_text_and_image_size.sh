#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The size of the text (`chart_text_width`, `chart_text_height`, in characters and lines) and the size of the image
# (`chart_image_width`, `chart_image_height`, in pixels) of the `Chart` format are separate settings:
# both can be set at once, and each representation takes its own.

function chart()
{
    $CLICKHOUSE_CLIENT --format Chart --output_format_pretty_color 0 "$@" --query "SELECT number AS x, number AS y FROM numbers(4)"
}

function image_size()
{
    chart --chart_output svg "$@" | grep -o -E '<svg [^>]*>' | grep -o -E '(width|height)="[0-9]+"' | paste -s -d ' ' -
}

function error()
{
    chart "$@" 2>&1 | grep -o -E 'The value [0-9]+ of the setting `[a-z_]+` is out of range: it must be 0 or between [0-9]+ and [0-9]+ [a-z]+' | sort -u
}

BOTH="--chart_text_width 30 --chart_text_height 6 --chart_image_width 300 --chart_image_height 200"

echo '-- both sizes are set at once: the text takes its own'
# shellcheck disable=SC2086
chart --chart_output unicode $BOTH

echo '-- and the image takes its own'
# shellcheck disable=SC2086
image_size $BOTH

echo '-- the size of the image does not change the text'
diff <(chart --chart_output unicode --chart_text_width 30 --chart_text_height 6) \
     <(chart --chart_output unicode --chart_text_width 30 --chart_text_height 6 --chart_image_width 1000 --chart_image_height 500) \
    && echo 'the same text'

echo '-- the size of the text does not change the image'
image_size --chart_image_width 300 --chart_image_height 200 --chart_text_width 100 --chart_text_height 30
echo '-- and the default size of the image'
image_size --chart_text_width 100 --chart_text_height 30

echo '-- a wrong size is refused for both representations, whichever is written'
error --chart_output unicode --chart_text_width 5
error --chart_output unicode --chart_text_height 100000
error --chart_output unicode --chart_image_width 50
error --chart_output unicode --chart_image_height 100000
error --chart_output svg --chart_text_width 5
error --chart_output svg --chart_text_height 100000
error --chart_output svg --chart_image_width 50
error --chart_output svg --chart_image_height 100000
