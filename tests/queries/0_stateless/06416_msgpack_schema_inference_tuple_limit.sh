#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `MsgPack` schema inference makes an array with elements of different types a `Tuple` with one element per array
# element. All such elements of one row are limited to 8192, checked before the element types are copied.

# The hex of an array of $1 elements: $1 - 1 integers, then the string "x".
function mixed_array()
{
    printf "dd%08x" "$1"
    printf '01%.0s' $(seq 2 "$1")
    printf 'a178'
}

function infer()
{
    $CLICKHOUSE_LOCAL -q "SELECT length(toTypeName(c1)), cityHash64(toTypeName(c1)), toTypeName(tupleElement(c1, -1)) FROM format(MsgPack, unhex('$1')) SETTINGS input_format_msgpack_number_of_columns = $2" 2>&1 \
        | grep -o -m1 -E '^[0-9]+.*|Too many elements in the Tuple types'
}

echo '-- at the limit and above it'
infer "$(mixed_array 8192)" 1
infer "$(mixed_array 8193)" 1

echo '-- the limit is for the whole row: two columns, and two nested arrays'
infer "$(mixed_array 4096)$(mixed_array 4096)" 2
infer "$(mixed_array 4096)$(mixed_array 4097)" 2
infer "92$(mixed_array 4096)$(mixed_array 4096)" 1
infer "92$(mixed_array 4097)$(mixed_array 4097)" 1

echo '-- an array of elements of one type is not limited'
$CLICKHOUSE_LOCAL -q "SELECT toTypeName(c1), length(c1) FROM format(MsgPack, unhex('dd000186a0') || repeat(unhex('01'), 100000)) SETTINGS input_format_msgpack_number_of_columns = 1"
