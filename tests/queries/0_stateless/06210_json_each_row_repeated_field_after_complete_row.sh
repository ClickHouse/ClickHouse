#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# With input_format_skip_unknown_fields = 0, a field repeated after all columns of a row were read is reported as a duplicate.
SETTINGS="input_format_json_ignore_unnecessary_fields = 1, input_format_skip_unknown_fields = 0, input_format_skip_duplicated_fields = 0"

$CLICKHOUSE_CLIENT -q "SELECT * FROM format(JSONEachRow, 'name String, url String', '{\"name\":\"x\",\"url\":\"a\",\"url\":\"b\"}') SETTINGS $SETTINGS" 2>&1 \
    | grep -m1 -o 'Duplicate field found while parsing JSONEachRow format: url'

$CLICKHOUSE_CLIENT -q "SELECT * FROM format(JSONEachRow, '\`n.a\` String, \`n.b\` String', '{\"n\":{\"a\":\"1\",\"b\":\"2\"},\"n\":{\"a\":\"3\"}}') SETTINGS input_format_import_nested_json = 1, $SETTINGS" 2>&1 \
    | grep -m1 -o 'Duplicate field found while parsing JSONEachRow format: n.a'

$CLICKHOUSE_CLIENT -q "SELECT * FROM format(JSONEachRow, 'name String, url String', '{\"name\":\"x\",\"url\":\"a\",\"other\":\"b\"}') SETTINGS $SETTINGS" 2>&1 \
    | grep -m1 -o 'Unknown field found while parsing JSONEachRow format: other'

# An empty nested object after all columns of a row were read loads.
$CLICKHOUSE_CLIENT -q "SELECT * FROM format(JSONEachRow, '\`n.a\` String, \`n.b\` String', '{\"n.a\":\"1\",\"n.b\":\"2\",\"n\":{}}') SETTINGS input_format_import_nested_json = 1, $SETTINGS"
