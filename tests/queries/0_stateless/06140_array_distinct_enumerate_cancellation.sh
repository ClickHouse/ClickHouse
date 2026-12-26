#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Each call processes one array whose element is 4096 references to the same value, so it hashes 4096 values per element
# while holding one. The oracle is the outer `timeout`; `ast_fuzzer_runs 0` keeps these calls out of the Stress test's server-side fuzzer.

ARGS=$(printf 'a, %.0s' $(seq 4095))a

check()
{
    local name=$1 query=$2
    if timeout 60 ${CLICKHOUSE_CLIENT} --max_execution_time 1 --timeout_overflow_mode throw --ast_fuzzer_runs 0 \
            --query "$query" 2>&1 | grep -q -F 'TIMEOUT_EXCEEDED'
    then
        echo "${name}: stopped at the deadline"
    else
        echo "${name}: still running after 60 seconds"
    fi
}

check arrayEnumerateDense "SELECT length(arrayEnumerateDense(${ARGS})) FROM (SELECT arrayWithConstant(materialize(8000000), 'x') AS a)"
check arrayEnumerateUniq "SELECT length(arrayEnumerateUniq(${ARGS})) FROM (SELECT arrayWithConstant(materialize(8000000), 'x') AS a)"
check arrayDistinct "SELECT length(arrayDistinct(arrayZip(${ARGS}))) FROM (SELECT arrayWithConstant(materialize(8000000), 'x') AS a)"
check constant "SELECT length(arrayEnumerateDense(${ARGS})) FROM (SELECT arrayWithConstant(8000000, 'x') AS a)"
