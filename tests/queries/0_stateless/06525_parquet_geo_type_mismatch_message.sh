#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The exception must name the requested geo type.

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.parquet"

$CLICKHOUSE_LOCAL -q "
    INSERT INTO FUNCTION file('$DATA_FILE', Parquet) SELECT (1., 2.)::Point AS g
    SETTINGS output_format_parquet_geometry_logical_type = 1, engine_file_truncate_on_insert = 1"

for type in Polygon MultiLineString
do
    echo "$type: $($CLICKHOUSE_LOCAL -q "SELECT * FROM file('$DATA_FILE', Parquet, 'g $type')" 2>&1 | grep -o -m1 'expected [a-z ]*')"
done

rm "$DATA_FILE"
