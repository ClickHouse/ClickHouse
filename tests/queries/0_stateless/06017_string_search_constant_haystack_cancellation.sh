#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A constant haystack with a needle column searches the whole haystack once per row inside one function call.
# The oracle is the outer `timeout`; `ast_fuzzer_runs 0` keeps these haystacks out of the Stress test's server-side fuzzer.

check()
{
    local name=$1 rows=$2 expression=$3 output
    output=$(timeout 60 ${CLICKHOUSE_CLIENT} --max_execution_time 1 --max_block_size "$rows" --max_rows_to_read 0 \
            --ast_fuzzer_runs 0 --query "SELECT sum(${expression}) FROM numbers(${rows})" 2>&1)
    if grep -q -F 'TIMEOUT_EXCEEDED' <<< "$output"
    then
        echo "${name}: stopped at the deadline"
    else
        echo "${name}: not stopped at the deadline, output within 60 seconds: '${output}'"
    fi
}

check match 65409 "match(repeat(repeat('a', 1000000), 16), materialize('a[a0-9]+b'))"
check position 1048576 "position(repeat(repeat('a', 1000000), 16), materialize('b'))"
check position_start 262144 "position(repeat(repeat('a', 1000000), 16), 'b', materialize(1))"
check position_start_needle 1048576 "positionCaseInsensitiveUTF8('', repeat(repeat('b', 1000000), 16), materialize(1))"
check position_utf8_start 262144 "positionUTF8(repeat(repeat('a', 1000000), 16), materialize('b'), 16000000)"
