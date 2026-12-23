#!/usr/bin/env bash

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# Analysis of deep query trees locks mutexes many times, and the thread fuzzer makes the test too slow.
unset "${!THREAD_FUZZER_@}"

# A long member access on an argument of a lambda in the function composition operator `|`
# is rejected with TOO_DEEP_RECURSION instead of overflowing the stack.
# A small stack makes a short chain enough.
function run_query()
{
    local output exit_code
    output=$(ulimit -s 1024; ${CLICKHOUSE_LOCAL} --max_expanded_ast_elements 100000000 --query "$1" 2>&1)
    exit_code=$?
    if [[ ${exit_code} -lt 128 ]] && grep -q -F 'TOO_DEEP_RECURSION' <<< "${output}"
    then
        echo 'OK'
    else
        echo "Exit code ${exit_code}"
        head -c 2000 <<< "${output}"
    fi
}

run_query "SELECT arrayMap(((a1, a2) -> a1$(rep '.x' 5000)) | (x -> 1), [1], [1]) FORMAT Null"
run_query "SELECT arrayMap(((a1) -> a1$(rep '.x' 5000)) | (x -> x) | (y -> 1), [1]) FORMAT Null"
run_query "SELECT arrayMap(((a1) -> arrayMap(arraySum(y -> a1$(rep '.x' 15000), [1]), [1])) | (z -> z), [1]) FORMAT Null"

# A short one still works.
{ echo -n 'SELECT arrayMap(((a1, a2) -> a1'; rep '.x' 100; echo -n ') | (x -> 1), [1], [1])'; } | $CLICKHOUSE_CURL -sS "${CLICKHOUSE_URL}&max_expanded_ast_elements=100000000" --data-binary @-
