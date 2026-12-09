#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A comma join of many tables becomes a long chain of JOINs.
# It must work or fail with `TOO_DEEP_RECURSION`, depending on the build. A small stack makes a short chain enough.

function comma_join()
{
    local query conditions output exit_code
    query="SELECT count() FROM numbers(1) AS t0"
    conditions="1"
    for ((i = 1; i < $1; i++))
    do
        query+=", numbers(1) AS t${i}"
        conditions+=" AND t$((i - 1)).number = t${i}.number"
    done
    query+=" WHERE ${conditions}"

    output=$(ulimit -s 1024; ${CLICKHOUSE_LOCAL} --max_query_size 0 --max_ast_elements 10000000 --max_expanded_ast_elements 10000000 <<< "${query}" 2>&1)
    exit_code=$?
    if [[ ${exit_code} == 0 && ${output} == 1 ]] || { [[ ${exit_code} -lt 128 ]] && grep -q -F 'TOO_DEEP_RECURSION' <<< "${output}"; }
    then
        echo 'OK'
    else
        echo "Exit code ${exit_code}"
        head -c 2000 <<< "${output}"
    fi
}

comma_join 500
comma_join 2500
