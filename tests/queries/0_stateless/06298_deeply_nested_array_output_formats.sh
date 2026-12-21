#!/usr/bin/env bash
# Tags: no-fasttest, no-msan, no-asan, no-tsan
# no-fasttest: needs the Avro format.
# no-msan: the analysis of a type this deep takes minutes under MSan.
# no-asan, no-tsan: the analysis of the query overflows the stack limit before the writer.

# Every subquery wraps the column of the previous one into more arrays, so the depth of the type is the product
# of two depths that the limits of the parser bound separately. Writing such a column must end in an exception.
# Building the type costs the square of its depth, so the query runs with a small stack: half of 3776 KiB, the
# limit of checkStackSize, is about 2x above the stack of the analysis and 2x below the stack of the writer.
# The writer adds the name of the column to the exception, so an exception of the analysis does not pass.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Analysis of deep query trees locks mutexes many times, and the thread fuzzer makes the test too slow.
unset "${!THREAD_FUZZER_@}"

output=$(ulimit -s 3776; python3 -c "
query = 'SELECT 1 AS x'
for _ in range(40):
    query = 'SELECT ' + '[' * 100 + 'x' + ']' * 100 + ' AS x FROM (' + query + ')'
print(query + ' FORMAT Avro')" | ${CLICKHOUSE_LOCAL} 2>&1)
exit_code=$?
if [[ ${exit_code} -lt 128 ]] && grep -q -F 'column x. (TOO_DEEP_RECURSION)' <<< "${output}"
then
    echo 'OK'
else
    echo "Exit code ${exit_code}"
    head -c 2000 <<< "${output}"
fi
