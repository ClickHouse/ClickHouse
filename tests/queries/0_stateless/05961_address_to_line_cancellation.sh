#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: the fast test build has no debug info

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `system.symbols` gives every symbol of the binary as a distinct address, so with a large `max_block_size`
# every row of a block is a DWARF lookup inside one function call. The oracle is the outer `timeout`: with
# debug info one block takes far longer than 60 seconds, and without it every lookup fails at once.

for function in addressToLine addressToLineWithInlines
do
    output=$(timeout 60 ${CLICKHOUSE_CLIENT} --allow_introspection_functions 1 --max_execution_time 1 \
        --max_block_size 1000000 --max_rows_to_read 0 --max_memory_usage 0 \
        --query "SELECT sum(length(${function}(address_begin))) FROM system.symbols FORMAT Null" 2>&1)
    status=$?
    if [ "$status" -eq 0 ] || grep -q -F 'TIMEOUT_EXCEEDED' <<< "$output"
    then
        echo "${function}: stopped in time"
    else
        echo "${function}: still running after 60 seconds (exit code ${status})"
    fi
done

# A repeated address is answered from the cache with the same value.

${CLICKHOUSE_CLIENT} --allow_introspection_functions 1 --query "
    SELECT count(), uniqExact(addressToLine(a)), uniqExact(addressToLineWithInlines(a))
    FROM (SELECT arrayJoin([address_begin, address_begin, address_begin]) AS a
        FROM (SELECT address_begin FROM system.symbols WHERE address_begin != 0 LIMIT 1))
"
