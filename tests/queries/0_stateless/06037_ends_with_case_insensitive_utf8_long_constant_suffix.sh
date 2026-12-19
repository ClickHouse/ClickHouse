#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A constant suffix much longer than every row; `ast_fuzzer_runs 0` keeps the 16 MB constant out of the server-side fuzzer.
timeout 60 ${CLICKHOUSE_CLIENT} --max_execution_time 30 --max_block_size 65536 --ast_fuzzer_runs 0 \
    --query "SELECT sum(endsWithCaseInsensitiveUTF8(materialize('b'), repeat(repeat('a', 1000000), 16))) FROM numbers(1048576)"
