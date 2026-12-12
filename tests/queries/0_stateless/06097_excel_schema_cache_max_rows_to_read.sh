#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.xlsx"

$CLICKHOUSE_LOCAL -q "SELECT arrayJoin([1, 1e20]) AS x FORMAT XLSX" > "$FILE"
# The schema cache only trusts files modified before the schema was cached.
touch -d '2000-01-01 00:00:00' "$FILE"

$CLICKHOUSE_LOCAL -q "
    SET schema_inference_use_cache_for_file = 1;
    DESCRIBE file('$FILE') SETTINGS input_format_max_rows_to_read_for_schema_inference = 1;
    SELECT x, toTypeName(x) FROM file('$FILE') SETTINGS input_format_max_rows_to_read_for_schema_inference = 2;"

rm -f "$FILE"
