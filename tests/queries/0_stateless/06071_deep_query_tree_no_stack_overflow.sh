#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Deep query trees must be processed or rejected with `TOO_DEEP_RECURSION`, depending on the build.
# A small stack makes a short chain enough.

function run_query()
{
    local output exit_code
    output=$(ulimit -s 1024; ${CLICKHOUSE_LOCAL} --max_query_size 0 --max_ast_elements 10000000 "${@:2}" <<< "$1" 2>&1)
    exit_code=$?
    if [[ ${exit_code} == 0 ]] || { [[ ${exit_code} -lt 128 ]] && grep -q -F 'TOO_DEEP_RECURSION' <<< "${output}"; }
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

# The tree of a query is dumped without analysis when secrets are displayed.
config="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.xml"
trap 'rm -f "${config}"' EXIT
echo '<clickhouse><display_secrets_in_show_and_select>1</display_secrets_in_show_and_select></clickhouse>' > "${config}"
query="EXPLAIN QUERY TREE run_passes = 0 SELECT 1 FROM t"
for ((i = 1; i < 10000; i++))
do
    query+=" JOIN t ON 1"
done
run_query "${query} FORMAT Null" --config-file "${config}" --format_display_secrets_in_show_and_select 1

# Each alias refers to the previous one, and all of them are folded to constants.
columns="0 AS a0"
for ((i = 1; i < 6000; i++))
do
    columns+=", a$((i - 1)) + 1 AS a${i}"
done
run_query "SELECT a5999 FROM (SELECT ${columns}) FORMAT Null" --max_expanded_ast_elements 1000000000
run_query "EXPLAIN QUERY TREE SELECT a5999 FROM (SELECT ${columns}) FORMAT Null" --max_expanded_ast_elements 1000000000
run_query "SELECT ${columns}, grouping(a5999), count() FROM numbers(1) GROUP BY GROUPING SETS ((a5999), ()) FORMAT Null" --max_expanded_ast_elements 1000000000

# A folded `GROUP BY` key of a secondary query.
columns="0 AS a0"
for ((i = 1; i < 1200; i++))
do
    columns+=", a$((i - 1))+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1+1 AS a${i}"
done
run_query "SELECT ${columns}, count() FROM numbers(1) GROUP BY a1199 FORMAT Null" --query_kind secondary_query --max_expanded_ast_elements 20000000000
