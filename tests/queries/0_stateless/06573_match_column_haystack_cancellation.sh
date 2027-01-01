#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# RE2 reads every row of a haystack column inside one function call, and this pattern costs it about 10 us per byte.
# The oracle is the outer `timeout`; `ast_fuzzer_runs 0` keeps these haystacks out of the Stress test's server-side fuzzer.

ROWS=20000
RUN="repeat('1', 1500)"
# `compile_regular_expressions 0`: the JIT matcher is linear for this pattern.
CLIENT="${CLICKHOUSE_CLIENT} --ast_fuzzer_runs 0 --compile_regular_expressions 0 --max_rows_to_read 0"

check()
{
    local name=$1 expression=$2 output
    output=$(timeout 60 ${CLIENT} --max_execution_time 1 --max_block_size "$ROWS" \
            --query "SELECT sum(${expression}) FROM numbers(${ROWS})" 2>&1)
    if grep -q -F 'TIMEOUT_EXCEEDED' <<< "$output"
    then
        echo "${name}: stopped at the deadline"
    else
        echo "${name}: not stopped at the deadline, output within 60 seconds: '${output}'"
    fi
}

check constant_pattern "match(materialize($RUN), '[0-9]{1,1000}a')"
check constant_pattern_with_substring "match(materialize(concat('abc', $RUN)), '[0-9]{1,1000}abc')"
check fixed_string_constant_pattern "match(materialize(toFixedString($RUN, 1500)), '[0-9]{1,1000}a')"
check fixed_string_constant_pattern_with_substring "match(materialize(toFixedString(concat('abc', $RUN), 1503)), '[0-9]{1,1000}abc')"
check pattern_column "match(materialize($RUN), materialize('[0-9]{1,1000}a'))"
check fixed_string_pattern_column "match(materialize(toFixedString($RUN, 1500)), materialize('[0-9]{1,1000}a'))"

# In `break` mode the function finishes its block instead of failing the query. The call is folded during analysis,
# where only the function itself could report the deadline.
${CLIENT} --max_execution_time 0.00001 --timeout_overflow_mode break \
    --query "SELECT arrayMap(x -> match(x, '[0-9]{1,1000}a'), arrayWithConstant(100, $RUN)) FORMAT Null" 2>&1 \
    && echo "break mode: no error"
