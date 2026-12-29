#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A 16 MB constant against 65536 rows. The outer `timeout` bounds a build that processes the constant once per row;
# `ast_fuzzer_runs = 0` keeps the constant out of the Stress test's server-side fuzzer.
check()
{
    timeout 60 ${CLICKHOUSE_CLIENT} --query "SELECT '$1', sum($2) FROM numbers(65536) SETTINGS max_block_size = 65536, ast_fuzzer_runs = 0" 2>&1 \
        || echo "$1: did not finish"
}

constant="repeat(repeat('a', 1000000), 16)"
check stringJaccardIndex "stringJaccardIndex(${constant}, materialize('a'))"
check stringJaccardIndexUTF8 "stringJaccardIndexUTF8(materialize('a'), ${constant})"
check editDistanceUTF8 "editDistanceUTF8(${constant}, materialize(''))"
check editDistanceRatioUTF8 "editDistanceRatioUTF8(${constant}, materialize(''))"
check stringSimilarityRatioUTF8 "stringSimilarityRatioUTF8(materialize(''), ${constant})"
