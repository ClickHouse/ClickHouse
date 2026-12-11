#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Analysis of deep query trees locks mutexes many times, and the thread fuzzer makes the test too slow.
unset "${!THREAD_FUZZER_@}"

# Deep query trees must be processed or rejected with `TOO_DEEP_RECURSION`, depending on the build.
# A small stack makes a short chain enough. The query is the value of the Python expression in the first argument.

function run_query()
{
    local output exit_code
    output=$(ulimit -s 1024; python3 -c "print($1)" | ${CLICKHOUSE_LOCAL} --max_query_size 0 --max_ast_elements 10000000 "${@:2}" 2>&1)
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
run_query "'CREATE TABLE t (c0 UInt64' + ''.join(f', c{i} UInt64 DEFAULT c{i - 1}' + ' + rand()' * 5 for i in range(1, 501)) + ') ENGINE = Memory'"

# A long chain of `DEFAULT` columns.
run_query "'CREATE TABLE t (c0 UInt64' + ''.join(f', c{i} UInt64 DEFAULT c{i - 1}' for i in range(1, 10001)) + ') ENGINE = Memory'"

# A chain of JOINs.
run_query "'SELECT count() FROM numbers(1) AS t0' + ''.join(f' JOIN numbers(1) AS t{i} ON 1' for i in range(1, 40000))"

# The tree of a query is dumped without analysis when secrets are displayed.
config="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.xml"
trap 'rm -f "${config}"' EXIT
echo '<clickhouse><display_secrets_in_show_and_select>1</display_secrets_in_show_and_select></clickhouse>' > "${config}"
run_query "'EXPLAIN QUERY TREE run_passes = 0 SELECT 1 FROM t' + ' JOIN t ON 1' * 9999 + ' FORMAT Null'" --config-file "${config}" --format_display_secrets_in_show_and_select 1

# Each alias refers to the previous one, and all of them are folded to constants.
folded="', '.join(['0 AS a0'] + [f'a{i - 1} + 1 AS a{i}' for i in range(1, 6000)])"
run_query "'SELECT a5999 FROM (SELECT ' + ${folded} + ') FORMAT Null'" --max_expanded_ast_elements 1000000000
run_query "'EXPLAIN QUERY TREE SELECT a5999 FROM (SELECT ' + ${folded} + ') FORMAT Null'" --max_expanded_ast_elements 1000000000
run_query "'SELECT ' + ${folded} + ', grouping(a5999), count() FROM numbers(1) GROUP BY GROUPING SETS ((a5999), ()) FORMAT Null'" --max_expanded_ast_elements 1000000000

# A folded `GROUP BY` key of a secondary query.
run_query "'SELECT ' + ', '.join(['0 AS a0'] + [f'a{i - 1}' + '+1' * 17 + f' AS a{i}' for i in range(1, 1200)]) + ', count() FROM numbers(1) GROUP BY a1199 FORMAT Null'" --query_kind secondary_query --max_expanded_ast_elements 20000000000
