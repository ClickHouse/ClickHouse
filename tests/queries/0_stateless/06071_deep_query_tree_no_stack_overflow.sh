#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Deep query trees must be processed or rejected with `TOO_DEEP_RECURSION`, depending on the build.
# A small stack makes a short chain enough.

function run_query()
{
    local output exit_code
    output=$(ulimit -s 1024; ${CLICKHOUSE_LOCAL} --max_query_size 0 --max_ast_elements 10000000 <<< "$1" 2>&1)
    exit_code=$?
    if [[ ${exit_code} == 0 ]] || grep -q -F 'TOO_DEEP_RECURSION' <<< "${output}"
    then
        echo 'OK'
    else
        echo "Exit code ${exit_code}"
        head -c 2000 <<< "${output}"
    fi
}

# Each `DEFAULT` expression refers to the previous column, so the chain is as deep as the number of columns.
columns="c0 UInt64"
for ((i = 1; i <= 500; i++))
do
    columns+=", c${i} UInt64 DEFAULT c$((i - 1)) + rand() + rand() + rand() + rand() + rand()"
done
run_query "CREATE TABLE t (${columns}) ENGINE = Memory"

# A long chain of `DEFAULT` columns.
columns="c0 UInt64"
for ((i = 1; i <= 10000; i++))
do
    columns+=", c${i} UInt64 DEFAULT c$((i - 1))"
done
run_query "CREATE TABLE t (${columns}) ENGINE = Memory"

# A chain of JOINs.
query="SELECT count() FROM numbers(1) AS t0"
for ((i = 1; i < 40000; i++))
do
    query+=" JOIN numbers(1) AS t${i} ON 1"
done
run_query "${query}"
