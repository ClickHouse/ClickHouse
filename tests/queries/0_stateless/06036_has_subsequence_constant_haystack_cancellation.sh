#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A constant haystack is scanned in full once per row inside one function call.
# The oracle is the outer `timeout`; `ast_fuzzer_runs 0` keeps these haystacks out of the Stress test's server-side fuzzer.

check()
{
    local name=$1 rows=$2 expression=$3
    if timeout 60 ${CLICKHOUSE_CLIENT} --max_execution_time 1 --max_block_size "$rows" --max_rows_to_read 0 \
            --ast_fuzzer_runs 0 --query "SELECT sum(${expression}) FROM numbers(${rows})" 2>&1 | grep -q -F 'TIMEOUT_EXCEEDED'
    then
        echo "${name}: stopped at the deadline"
    else
        echo "${name}: still running after 60 seconds"
    fi
}

check hasSubsequence 1048576 "hasSubsequence(repeat(repeat('a', 1000000), 16), materialize('b'))"
check hasSubsequenceUTF8 1048576 "hasSubsequenceUTF8(repeat(repeat('a', 1000000), 16), materialize('b'))"
check constant_needle 1048576 "hasSubsequence(repeat(repeat('a', 1000000), 16), 'b')"
