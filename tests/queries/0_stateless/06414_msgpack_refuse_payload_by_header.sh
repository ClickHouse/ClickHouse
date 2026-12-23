#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The `MsgPack` input format refuses a string, binary or extension that cannot go into the column by its header,
# without reading its payload: the error is the same when the data ends right after the header.

function read_header_only()
{
    printf "$1" | $CLICKHOUSE_LOCAL --input-format MsgPack --structure "x $2" -q "SELECT * FROM table" 2>&1 \
        | grep -o -m1 -E 'Unexpected size|Unexpected end of file|\([A-Z_]+\)$'
}

read_header_only '\xdb\xff\xff\xff\xff' 'UInt8'
read_header_only '\xc6\xff\xff\xff\xff' 'Nullable(UInt64)'
read_header_only '\xdb\x00\x00\x01\x00' 'FixedString(1)'
read_header_only '\xdb\x00\x00\x01\x00' 'UUID'
read_header_only '\xc6\x00\x00\x00\x04' 'Int128'
read_header_only '\xc6\x00\x00\x00\x04' 'LowCardinality(Nullable(UUID))'
read_header_only '\xc9\xff\xff\xff\xff\x05' 'UUID'
read_header_only '\xc9\xff\xff\xff\xff\x02' 'String'
read_header_only '\xc9\x00\x00\x00\x20\x02' 'UUID'
read_header_only '\x91\xdb\xff\xff\xff\xff' 'Array(UInt8)'
read_header_only '\x81\x01\xdb\xff\xff\xff\xff' 'Map(UInt8, FixedString(4))'

# A value that fits the column is still refused as truncated.
read_header_only '\xdb\x00\x00\x01\x00' 'String'
read_header_only '\xc4\x10' 'Int128'
