#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The settings that depend on the terminal, when they are set explicitly, are the settings of the query with
# `--server-side-formatting` as without it: the query sees them, and an explicit height of a chart is not automatic.
query="SELECT getSetting('output_format_pretty_max_rows'), getSetting('chart_output'), getSetting('chart_text_height'), getSetting('output_format_pretty_color') FORMAT TSV"
options="--output_format_pretty_max_rows 3 --chart_output unicode --chart_text_height 30 --output_format_pretty_color 0"
# shellcheck disable=SC2086
$CLICKHOUSE_CLIENT $options --query "$query"
# shellcheck disable=SC2086
$CLICKHOUSE_CLIENT --server-side-formatting $options --query "$query"

query="SELECT number AS x FROM numbers(5) FORMAT Chart SETTINGS chart_type = 'heatmap'"
$CLICKHOUSE_CLIENT --chart_output unicode --chart_text_height 30 --query "$query" < /dev/null | wc -l
$CLICKHOUSE_CLIENT --server-side-formatting --chart_output unicode --chart_text_height 30 --query "$query" < /dev/null | wc -l
