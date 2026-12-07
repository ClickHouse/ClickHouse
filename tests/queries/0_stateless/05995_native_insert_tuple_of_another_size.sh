#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

$CLICKHOUSE_CLIENT -q "
    CREATE TABLE tab
    (
        point Tuple(UInt8, UInt8),
        points Array(Tuple(UInt8, UInt8)),
        name Tuple(LowCardinality(String), UInt8)
    )
    ENGINE = MergeTree ORDER BY tuple();
"

# Blocks sent over the native protocol.
python3 "$CUR_DIR"/05995_native_insert_tuple_of_another_size.python

# The same block of one `point Tuple(UInt8)` row as the data of an `INSERT` over HTTP.
for async_insert in 0 1
do
    printf '\x01\x01\x05point\x0cTuple(UInt8)\x07' \
        | ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&input_format_native_allow_types_conversion=0&async_insert=${async_insert}&wait_for_async_insert=1&query=INSERT+INTO+tab+(point)+FORMAT+Native" --data-binary @- \
        | grep -o -F '(TYPE_MISMATCH)'
done

# The server is alive and has only the rows of the accepted blocks.
$CLICKHOUSE_CLIENT -q "
    SELECT * FROM tab ORDER BY ALL;
    DROP TABLE tab;
"
