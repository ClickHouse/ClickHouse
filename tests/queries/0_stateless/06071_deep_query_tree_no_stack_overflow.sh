#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Each `DEFAULT` expression refers to the previous column, so the analyzed expression of the last column
# is as deep as the whole chain. It must be accepted or fail with `TOO_DEEP_RECURSION`, depending on the build.
# A small stack makes a short chain enough.

columns="c0 UInt64"
for ((i = 1; i <= 500; i++))
do
    columns+=", c${i} UInt64 DEFAULT c$((i - 1)) + rand() + rand() + rand() + rand() + rand()"
done

output=$(ulimit -s 1024; ${CLICKHOUSE_LOCAL} --query "CREATE TABLE t (${columns}) ENGINE = Memory" 2>&1)
exit_code=$?
if [[ ${exit_code} == 0 ]] || grep -q -F 'TOO_DEEP_RECURSION' <<< "${output}"
then
    echo 'OK'
else
    echo "Exit code ${exit_code}"
    head -c 2000 <<< "${output}"
fi
