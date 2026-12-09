#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Each `DEFAULT` expression refers to the previous column, so the chain is as deep as the number of columns.
# It must be accepted or fail with `TOO_DEEP_RECURSION`, depending on the build.
# A small stack makes a short chain enough.

function create_table()
{
    local output exit_code
    output=$(ulimit -s 1024; ${CLICKHOUSE_LOCAL} --max_query_size 0 --max_ast_elements 10000000 <<< "CREATE TABLE t ($1) ENGINE = Memory" 2>&1)
    exit_code=$?
    if [[ ${exit_code} == 0 ]] || grep -q -F 'TOO_DEEP_RECURSION' <<< "${output}"
    then
        echo 'OK'
    else
        echo "Exit code ${exit_code}"
        head -c 2000 <<< "${output}"
    fi
}

# Deep expressions.
columns="c0 UInt64"
for ((i = 1; i <= 500; i++))
do
    columns+=", c${i} UInt64 DEFAULT c$((i - 1)) + rand() + rand() + rand() + rand() + rand()"
done
create_table "${columns}"

# Many columns.
columns="c0 UInt64"
for ((i = 1; i <= 10000; i++))
do
    columns+=", c${i} UInt64 DEFAULT c$((i - 1))"
done
create_table "${columns}"
