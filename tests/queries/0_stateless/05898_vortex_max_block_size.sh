#!/usr/bin/env bash
# Tags: no-fasttest, no-msan
# The Vortex format requires Rust.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh
set -euo pipefail

DATA_FILE="$CLICKHOUSE_TMP/test_$CLICKHOUSE_TEST_UNIQUE_NAME.vortex"
WIDE_FILE="$CLICKHOUSE_TMP/test_${CLICKHOUSE_TEST_UNIQUE_NAME}_wide.vortex"
trap 'rm -f "$DATA_FILE" "$WIDE_FILE"' EXIT

$CLICKHOUSE_LOCAL -q "
    SELECT number AS n, arrayMap(i -> concat(toString(number), '-', toString(i)), range(number % 5)) AS a
    FROM numbers(17) INTO OUTFILE '$DATA_FILE' TRUNCATE FORMAT Vortex"

$CLICKHOUSE_LOCAL -q "
    SET input_format_vortex_max_block_size = 4, max_threads = 1, input_format_vortex_preserve_order = 1, schema_inference_make_columns_nullable = 0;
    SELECT min(blockSize()), max(blockSize()), groupArray(n) = range(17),
           countIf(n != _row_number OR a != arrayMap(i -> concat(toString(n), '-', toString(i)), range(n % 5)))
    FROM file('$DATA_FILE', Vortex);

    SELECT min(blockSize()), max(blockSize()), sum(_row_number)
    FROM file('$DATA_FILE', Vortex)
    SETTINGS use_cache_for_count_from_files = 0;

    SELECT count(), max(blockSize()), sum(n)
    FROM file('$DATA_FILE', Vortex)
    SETTINGS input_format_vortex_max_block_size = 1;"

# Every kind of exported value, read in blocks of 7 rows, has to match the same file read in one block.
$CLICKHOUSE_LOCAL -q "
    SELECT
        number AS n,
        toString(number) AS s,
        if(number % 3 = 0, NULL, repeat(toString(number), 5)) AS ns,
        if(number % 2 = 0, NULL, number) AS nullable,
        range(number % 4) AS arr,
        arrayMap(x -> toString(x), range(number % 5)) AS strings,
        tuple(number, toString(number)) AS t,
        toDecimal64(number, 3) / 8 AS dec,
        toDate32('2020-01-01') + number AS d,
        toDateTime64('2020-01-01 01:02:03.123456', 6, 'UTC') + number AS dt,
        toFloat64(number) / 7 AS f,
        number % 2 = 0 AS b
    FROM numbers(1000) INTO OUTFILE '$WIDE_FILE' TRUNCATE FORMAT Vortex"

read_wide()
{
    $CLICKHOUSE_LOCAL --input_format_vortex_max_block_size "$1" --max_threads 1 --input_format_vortex_preserve_order 1 \
        -q "SELECT * FROM file('$WIDE_FILE', Vortex) FORMAT TSV"
}

cmp <(read_wide 7) <(read_wide 65409) && echo "blocks of 7 rows match"
$CLICKHOUSE_LOCAL --input_format_vortex_max_block_size 7 -q "SELECT count(), max(blockSize()), sum(n) FROM file('$WIDE_FILE', Vortex)"
