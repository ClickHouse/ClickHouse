#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The compressor tool writes `ALP` blocks and the server reads them. When the tests run against an s390x server, the tool
# is little-endian and the server is big-endian, so the test fails if the blocks depend on the byte order of the host.

function check()
{
    local variant=$1
    local expression=$2

    $CLICKHOUSE_CLIENT --query "CREATE TABLE t_$variant (value Float64) ENGINE = Memory"

    # One full block of 1024 values and one partial block.
    $CLICKHOUSE_CLIENT --query "SELECT $expression FROM numbers(1500) FORMAT RowBinary" \
        | $CLICKHOUSE_COMPRESSOR --codec "ALP($variant)" \
        | $CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL&decompress=1&query=INSERT+INTO+t_$variant+FORMAT+RowBinary" --data-binary @-

    $CLICKHOUSE_CLIENT --query "
        SELECT '$variant', count(), arraySort(groupArray(reinterpretAsUInt64(value))) =
            (SELECT arraySort(groupArray(reinterpretAsUInt64($expression))) FROM numbers(1500))
        FROM t_$variant;
        DROP TABLE t_$variant"
}

check STD "round((number + 100000) / 100, 2)"
check RD "sqrt(number + 1)"
