#!/usr/bin/env bash
# Tags: no-fasttest, no-msan

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e

WORKING_DIR=$(mktemp -d "${CLICKHOUSE_TMP}/vortex_column_compression.XXXXXX")
trap 'rm -rf "$WORKING_DIR"' EXIT

QUERY='SELECT sin(number * 0.37) * 1e6 AS `filter.value`, cos(number * 0.37) * 1e6 AS payload FROM numbers(100000)'

write_vortex() {
    local name=$1
    local settings=$2
    $CLICKHOUSE_LOCAL -q "$QUERY FORMAT Vortex SETTINGS $settings" > "$WORKING_DIR/$name.vortex"
}

write_vortex default "output_format_vortex_compression = 'default'"
write_vortex compact "output_format_vortex_compression = 'compact'"
write_vortex compact_payload "output_format_vortex_compression_by_column = {'filter.value': 'default', 'payload': 'compact'}"
$CLICKHOUSE_LOCAL -q "
    INSERT INTO FUNCTION file('$WORKING_DIR/default_filter.vortex', Vortex, '\`filter.value\` Float64, payload Float64')
    $QUERY SETTINGS output_format_vortex_compression = 'compact', output_format_vortex_compression_by_column = {'filter.value': 'default'}"

default_size=$(stat -c %s "$WORKING_DIR/default.vortex")
compact_size=$(stat -c %s "$WORKING_DIR/compact.vortex")
expected=$($CLICKHOUSE_LOCAL -q "SELECT sum(cityHash64(\`filter.value\`, payload)) FROM ($QUERY) WHERE \`filter.value\` > 0")
for name in compact_payload default_filter; do
    file="$WORKING_DIR/$name.vortex"
    size=$(stat -c %s "$file")
    actual=$($CLICKHOUSE_LOCAL -q "SELECT sum(cityHash64(\`filter.value\`, payload)) FROM file('$file', Vortex) WHERE \`filter.value\` > 0")
    echo "$name size between global presets: $((compact_size < size && size < default_size))"
    [[ "$actual" == "$expected" ]] && echo "$name round trip" || exit 1
done

$CLICKHOUSE_LOCAL --multiquery -q "
    INSERT INTO FUNCTION file('$WORKING_DIR/unknown_column.vortex', Vortex, 'x UInt8')
        SELECT 1 SETTINGS output_format_vortex_compression_by_column = {'y': 'compact'}; -- { serverError NOT_FOUND_COLUMN_IN_BLOCK }
    INSERT INTO FUNCTION file('$WORKING_DIR/unknown_preset.vortex', Vortex, 'x UInt8')
        SELECT 1 SETTINGS output_format_vortex_compression_by_column = {'x': 'unknown'}; -- { serverError BAD_ARGUMENTS }
    INSERT INTO FUNCTION file('$WORKING_DIR/duplicate_column.vortex', Vortex, 'x UInt8')
        SELECT 1 SETTINGS output_format_vortex_compression_by_column = {'x': 'default', 'x': 'compact'}; -- { serverError BAD_ARGUMENTS }
    SELECT 1 AS x, 'a' AS x FORMAT Vortex SETTINGS output_format_vortex_compression_by_column = {'x': 'compact'}; -- { clientError AMBIGUOUS_COLUMN_NAME }
" > /dev/null
