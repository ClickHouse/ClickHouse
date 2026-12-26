#!/usr/bin/env bash
# Tags: no-parallel, no-fasttest
# no-parallel: fail points are server-wide.

# Two threads pause at `infinite_sleep` and one `SYSTEM NOTIFY FAILPOINT` resumes both.
# After that nothing is paused, so `SYSTEM WAIT FAILPOINT ... PAUSE` must wait for a new pause
# instead of returning at once because two pauses were counted against one notification.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

trap '$CLICKHOUSE_CLIENT -q "SYSTEM DISABLE FAILPOINT infinite_sleep"' EXIT

$CLICKHOUSE_CLIENT -q "SYSTEM ENABLE FAILPOINT infinite_sleep"

timeout 120 $CLICKHOUSE_CLIENT --query_id "a_${CLICKHOUSE_TEST_UNIQUE_NAME}" -q "SELECT sleep(0) FORMAT Null" &
A_PID=$!
timeout 120 $CLICKHOUSE_CLIENT --query_id "b_${CLICKHOUSE_TEST_UNIQUE_NAME}" -q "SELECT sleep(0) FORMAT Null" &
B_PID=$!

# `SELECT sleep(0)` does nothing but pause at the fail point, so a query that has run for a
# second is parked there.
for _ in $(seq 1 600)
do
    if [ "$($CLICKHOUSE_CLIENT -q "SELECT count() FROM system.processes WHERE query_id IN ('a_${CLICKHOUSE_TEST_UNIQUE_NAME}', 'b_${CLICKHOUSE_TEST_UNIQUE_NAME}') AND elapsed > 1")" = "2" ]
    then
        break
    fi
    sleep 0.1
done

$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT infinite_sleep"
wait "$A_PID" "$B_PID"

# `timeout` exits with 124 when `WAIT` is still blocked, which is the expected result here.
timeout 3 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT infinite_sleep PAUSE" 2>/dev/null
echo "WAIT with no thread paused: $?"

timeout 120 $CLICKHOUSE_CLIENT -q "SELECT sleep(0) FORMAT Null" &
C_PID=$!

timeout 120 $CLICKHOUSE_CLIENT -q "SYSTEM WAIT FAILPOINT infinite_sleep PAUSE"
echo "WAIT with a new thread paused: $?"

$CLICKHOUSE_CLIENT -q "SYSTEM NOTIFY FAILPOINT infinite_sleep"
wait "$C_PID"
