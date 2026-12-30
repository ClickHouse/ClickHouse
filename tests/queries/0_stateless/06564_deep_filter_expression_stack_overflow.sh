#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The thread fuzzer makes the analysis of deep expressions too slow.
unset "${!THREAD_FUZZER_@}"

# A filter given outside of the query text is not subject to `max_ast_depth`, and one that calls a chain of SQL functions is as
# deep as all their bodies together. Such a filter must be rejected. A small stack makes a short chain enough.
function check()
{
    local output exit_code
    output=$(ulimit -s 1024; { echo "CREATE TABLE t (x UInt64) ENGINE = Memory;"; python3 -c "$1"; } | ${CLICKHOUSE_LOCAL} 2>&1)
    exit_code=$?
    if [[ ${exit_code} -lt 128 ]] && grep -q -F 'TOO_DEEP_RECURSION' <<< "${output}"
    then
        echo 'TOO_DEEP_RECURSION'
    else
        echo "Exit code ${exit_code}"
        head -c 2000 <<< "${output}"
    fi
}

filter="max_parser_depth = 0, additional_table_filters = {'t': 'x"
check "print(\"SELECT * FROM t SETTINGS $filter\" + ' + 1' * 2000 + \" > 0'}\")"
check "print(\"SELECT * FROM t SETTINGS $filter\" + ' + 1' * 15000 + \" > 0'}\")"
check "print(\"SELECT * FROM numbers(1) AS a LEFT JOIN LATERAL (SELECT x FROM t WHERE x = a.number) AS s ON true SETTINGS allow_experimental_lateral_join = 1, allow_experimental_correlated_subqueries = 1, $filter\" + ' + 1' * 15000 + \" > 0'}\")"

check "
print('CREATE FUNCTION f0 AS x -> x' + ' + 1' * 50 + ';')
for i in range(1, 200): print(f'CREATE FUNCTION f{i} AS x -> f{i - 1}(x)' + ' + 1' * 50 + ';')
print('CREATE ROW POLICY p ON t USING f199(x) > 0 TO ALL')"
