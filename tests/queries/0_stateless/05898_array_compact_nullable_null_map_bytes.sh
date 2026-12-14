#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Any non-zero byte of a null map is NULL: two consecutive NULLs stored as 1 and 2 are equal for `arrayCompact`.
$CLICKHOUSE_LOCAL --query "SELECT [NULL, NULL, 1, 1]::Array(Nullable(UInt8)) AS a FORMAT Native" \
    | python3 -c "
import sys
data = bytearray(sys.stdin.buffer.read())
assert data[-8:-4] == b'\x01\x01\x00\x00'
data[-7] = 2
sys.stdout.buffer.write(data)" \
    | $CLICKHOUSE_LOCAL --input-format Native --query "SELECT arrayCompact(a), arrayCompact(CAST(a, 'Array(Nullable(Float64))')) FROM table"
