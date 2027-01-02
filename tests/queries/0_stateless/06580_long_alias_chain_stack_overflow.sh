#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The thread fuzzer makes the analysis of long queries too slow.
unset "${!THREAD_FUZZER_@}"

# WITH <first> AS f0, f0 AS f1, f1 AS f2, ... SELECT <select>
function alias_chain()
{
    local first=$1 length=$2 select=$3
    echo "WITH ${first} AS f0$(seq 1 "${length}" | awk '{ printf ", f%d AS f%d", $1 - 1, $1 }') SELECT ${select}"
}

# A long chain is rejected with TOO_DEEP_RECURSION instead of overflowing the stack.
# A small stack makes a short chain enough.
function check_long_chain()
{
    local output exit_code
    output=$(ulimit -s 1024; alias_chain "$@" | ${CLICKHOUSE_LOCAL} 2>&1)
    exit_code=$?
    if [[ ${exit_code} -lt 128 ]] && grep -q -F 'TOO_DEEP_RECURSION' <<< "${output}"
    then
        echo 'OK'
    else
        echo "Exit code ${exit_code}"
        head -c 2000 <<< "${output}"
    fi
}

check_long_chain '1' 5000 'f5000'
check_long_chain 'x -> 1' 5000 'f5000(0)'
# `if` and `multiIf` ignore the exception of an argument that is not chosen, but not this one. Otherwise the next use of the alias would read the column.
check_long_chain '1' 5000 'if(1, 1, f5000), f5000 FROM (SELECT 42 AS f5000)'
check_long_chain '1' 5000 'multiIf(1, 1, f5000), f5000 FROM (SELECT 42 AS f5000)'

# A short one still works.
alias_chain '1' 20 'f20' | ${CLICKHOUSE_LOCAL}
alias_chain 'x -> x + 1' 20 'f20(1)' | ${CLICKHOUSE_LOCAL}
