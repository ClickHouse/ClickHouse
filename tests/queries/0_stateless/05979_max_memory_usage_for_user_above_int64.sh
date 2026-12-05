#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A separate user, so that its memory tracker is not shared with the queries of other tests.
user="u_${CLICKHOUSE_DATABASE}"
${CLICKHOUSE_CLIENT} -q "
    DROP USER IF EXISTS $user;
    CREATE USER $user IDENTIFIED WITH no_password;
    GRANT SELECT ON system.numbers TO $user"

# The first query of the user sets the limit.
${CLICKHOUSE_CLIENT} --user "$user" -q "SELECT 1 SETTINGS max_memory_usage_for_user = 9300000000000000000"

# A query denominator above the Int64 range still makes the query a candidate for the user overcommit tracker.
${CLICKHOUSE_CLIENT} --user "$user" -q "
    SELECT length(groupArray(number)) FROM numbers(1000000)
    SETTINGS max_threads = 1, max_memory_usage = 0, max_memory_usage_for_user = 4000000,
        memory_overcommit_ratio_denominator = 9300000000000000000, memory_overcommit_ratio_denominator_for_user = 0,
        memory_usage_overcommit_max_wait_microseconds = 10000" 2>&1 | grep -o -m1 'Query was selected to stop by OvercommitTracker'

# While another query of the user runs, the next query can only raise the limit.
${CLICKHOUSE_CLIENT} --user "$user" --function_sleep_max_microseconds_per_block 0 -q "
    SELECT count() FROM numbers(600) WHERE sleepEachRow(0.1) = 0
    SETTINGS max_block_size = 1, max_memory_usage_for_user = 20000000 FORMAT Null" 2>/dev/null &
holder=$!
trap 'kill $holder 2>/dev/null' EXIT

for _ in {1..600}; do
    running=$(${CLICKHOUSE_CLIENT} -q "SELECT count() FROM system.processes WHERE user = '$user'")
    [ "$running" -ge 1 ] && break
    sleep 0.1
done
if [ "$running" -lt 1 ]; then
    echo "the holding query never started"
    exit 1
fi

${CLICKHOUSE_CLIENT} --user "$user" -q "
    SELECT length(groupArray(number)) FROM numbers(4000000)
    SETTINGS max_memory_usage = 0, max_memory_usage_for_user = 9300000000000000000"

${CLICKHOUSE_CLIENT} -q "KILL QUERY WHERE user = '$user' SYNC FORMAT Null"
wait $holder 2>/dev/null
${CLICKHOUSE_CLIENT} -q "DROP USER $user"
