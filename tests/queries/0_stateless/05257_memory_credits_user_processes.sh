#!/usr/bin/env bash
# `system.user_processes` must show up-to-date `MemoryCredits` for a running query that allocated memory
# and then holds it idle (without any allocation or free): the per-user counters are snapshotted only
# after the held interval of the running queries of the user has been charged.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

USER="test_user_05257_$(random_str 10)"
QUERY_ID="05257_${CLICKHOUSE_DATABASE}_$(random_str 10)"

$CLICKHOUSE_CLIENT -q "DROP USER IF EXISTS $USER"
$CLICKHOUSE_CLIENT -q "CREATE USER $USER"
$CLICKHOUSE_CLIENT -q "GRANT SELECT ON system.numbers TO $USER"

# Build an IN-set of at least 32 MiB (2000 strings of 16 KiB) and hold it while sleeping 4 x 3 seconds.
# `max_block_size = 1` makes `sleepEachRow` run once per single-row block, within the 3-second cap.
# The query is sent over HTTP and with `query_metric_log_interval = 0`: the native client requests profile
# events from the server periodically and `system.query_metric_log` snapshots the query periodically, and
# both also charge the held interval, so a stale per-user snapshot would not be observable with them.
# Spilling of the set to disk is disabled: with a randomized `max_bytes_before_external_set` the set is not held in memory.
# `max_untracked_memory` is pinned, so that the small allocations between the sleeps stay in the thread-local balance.
${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}&user=${USER}&query_id=${QUERY_ID}&max_threads=1&max_block_size=1&query_metric_log_interval=0&max_bytes_before_external_set=0&max_bytes_ratio_before_external_set=0&max_untracked_memory=4194304" -d "
    SELECT number FROM system.numbers
    WHERE sleepEachRow(3) = 0
      AND concat(repeat('x', 16384), toString(number)) IN (SELECT concat(repeat('x', 16384), toString(number)) FROM system.numbers LIMIT 2000)
    LIMIT 4
    FORMAT Null" &
QUERY_PID=$!

# Measure the credits over an interval in which the query only holds the set: both snapshots are taken
# within the same sleep, after the first one finished (`SleepFunctionCalls` is incremented after each sleep,
# and the set is built before the first one). Then the credits can grow only by the snapshot-time charge of
# the held interval. If the interval spans the end of a sleep, the measurement is repeated.
result=""
for _ in {1..600}; do
    kill -0 "$QUERY_PID" 2>/dev/null || break
    before=$($CLICKHOUSE_CLIENT -q "SELECT ProfileEvents['SleepFunctionCalls'], ProfileEvents['MemoryCredits'] FROM system.user_processes WHERE user = '$USER'")
    read -r calls_before credits_before <<< "$before"
    if [ -z "$calls_before" ] || [ "$calls_before" -lt 1 ]; then
        sleep 0.1
        continue
    fi
    sleep 1
    after=$($CLICKHOUSE_CLIENT -q "SELECT ProfileEvents['SleepFunctionCalls'], ProfileEvents['MemoryCredits'] FROM system.user_processes WHERE user = '$USER'")
    read -r calls_after credits_after <<< "$after"
    if [ "$calls_after" = "$calls_before" ]; then
        result=$($CLICKHOUSE_CLIENT -q "SELECT $credits_after > $credits_before")
        break
    fi
done

wait

echo "${result:-no measurement within a single sleep}"

$CLICKHOUSE_CLIENT -q "DROP USER $USER"
