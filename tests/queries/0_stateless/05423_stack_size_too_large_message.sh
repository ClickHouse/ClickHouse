#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The message of the `TOO_DEEP_RECURSION` exception thrown by `checkStackSize` is sent to the client,
# so it must not contain the addresses of the stack and the frame of the server.
# Parsing a deeply nested expression without a limit on the parser depth recurses until the stack check fires.
# (Two `Merge` tables reading from each other no longer reach the stack check: the cycle is detected earlier.)

query="SELECT $(printf '(%.0s' {1..200000})1$(printf ')%.0s' {1..200000})"

# The query is too long for a command line argument, so pass it through stdin.
output=$(${CLICKHOUSE_LOCAL} --max_parser_depth 0 --max_query_size 0 <<< "$query" 2>&1)

# `grep -c` exits with code 1 when the count is zero, so do not let it fail the test.
grep -c -F 'Stack size too large' <<< "$output" ||:
grep -c -F 'address' <<< "$output" ||:
