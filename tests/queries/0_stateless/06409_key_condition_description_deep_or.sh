#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Analysis of deep query trees locks mutexes many times, and the thread fuzzer makes the test too slow.
unset "${!THREAD_FUZZER_@}"

# A long `OR` chain over the primary key makes a deep tree of the key condition, which `EXPLAIN indexes = 1` describes.
# It must work or fail with `TOO_DEEP_RECURSION`, depending on the build. A small stack makes a short chain enough.

output=$(ulimit -s 1024; python3 -c "print('CREATE TABLE t (x UInt64) ENGINE = MergeTree ORDER BY x; INSERT INTO t SELECT number FROM numbers(10); EXPLAIN indexes = 1 SELECT * FROM t WHERE ' + ' OR '.join(f'x < {2 * i}' for i in range(10000)))" \
    | ${CLICKHOUSE_LOCAL} --max_query_size 0 --max_ast_elements 10000000 --format Null 2>&1)
exit_code=$?
if [[ ${exit_code} == 0 && -z ${output} ]] || { [[ ${exit_code} -lt 128 ]] && grep -q -F 'TOO_DEEP_RECURSION' <<< "${output}"; }
then
    echo 'OK'
else
    echo "Exit code ${exit_code}"
    head -c 2000 <<< "${output}"
fi
