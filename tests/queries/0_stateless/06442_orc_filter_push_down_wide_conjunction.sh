#!/usr/bin/env bash
# Tags: no-fasttest
# - no-fasttest: ORC is not built in fasttest

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Filter push down of a condition with thousands of operands: https://github.com/ClickHouse/ClickHouse/issues/146047
# `count()` under `indexHint` is the number of rows read, 1000 per row group.

DATA_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.orc"
trap 'rm -f "${DATA_FILE}"' EXIT

$CLICKHOUSE_LOCAL -q "
    INSERT INTO FUNCTION file('${DATA_FILE}', ORC) SELECT number::Int64 AS x FROM numbers(10000)
    SETTINGS output_format_orc_row_index_stride = 1000, engine_file_truncate_on_insert = 1, max_insert_threads = 1"

# The query is passed to stdin, as the length of one command line argument is limited.
function rows_read()
{
    echo "SELECT count() FROM file('${DATA_FILE}', ORC, 'x Nullable(Int64)') WHERE indexHint($1) SETTINGS input_format_orc_filter_push_down = 1" | $CLICKHOUSE_LOCAL
}

rows_read "and(x < 1500, $(seq -s ', ' -f 'sin(x) < %.0f' 1 5000))"
rows_read "or($(seq -s ', ' -f 'x < %.0f' 1 5000))"
rows_read "(x < 500 AND sin(x) < 1) OR x = 4200 OR (x >= 9500 AND (sin(x) < 1 OR sin(x) < 2))"
