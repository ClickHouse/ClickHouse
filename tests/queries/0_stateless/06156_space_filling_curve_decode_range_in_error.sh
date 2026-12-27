#!/usr/bin/env bash

CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=none

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

# The range checks of mortonDecode and hilbertDecode must print their limits as numbers, not as raw bytes.
for query in \
    "SELECT mortonDecode(0, 1)" \
    "SELECT mortonDecode(tuple(9), 1)" \
    "SELECT hilbertDecode(0, 1)" \
    "SELECT hilbertDecode((1, 33), 1)"
do
    $CLICKHOUSE_CLIENT --query "$query" 2>&1 | grep -oE 'should be a number in range [0-9]+-[0-9]+'
done
