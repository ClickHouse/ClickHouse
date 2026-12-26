#!/usr/bin/env bash
# Tags: no-fasttest, no-sanitizers-lsan, long
# Test that KILL QUERY works for queries blocked on dictionary loading.
# Ref: https://github.com/ClickHouse/ClickHouse/issues/97559

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

query_id="kill_query_dict_load_${CLICKHOUSE_DATABASE}_$RANDOM"
client_output="${CLICKHOUSE_TMP}/kill_query_dict_load_${CLICKHOUSE_DATABASE}_$RANDOM.out"
loader_query_id="kill_query_dict_load_loader_${CLICKHOUSE_DATABASE}_$RANDOM"
loader_output="${CLICKHOUSE_TMP}/kill_query_dict_load_loader_${CLICKHOUSE_DATABASE}_$RANDOM.out"

client_pid=""
loader_pid=""

cleanup()
{
    $CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "KILL QUERY WHERE query_id IN ('$query_id', '$loader_query_id')" >/dev/null 2>&1 || true
    [ -n "$client_pid" ] && wait "$client_pid" 2>/dev/null
    [ -n "$loader_pid" ] && wait "$loader_pid" 2>/dev/null
    $CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "DROP DICTIONARY IF EXISTS ${CLICKHOUSE_DATABASE}.slow_dict" >/dev/null 2>&1 || true
    rm -f "$loader_output" "$client_output"
}
trap cleanup EXIT

dictionary_status()
{
    $CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "SELECT status FROM system.dictionaries WHERE database = '${CLICKHOUSE_DATABASE}' AND name = 'slow_dict' SETTINGS use_query_cache = 0"
}

# The source query sleeps for 60 seconds, so the load is still running when KILL QUERY arrives.
$CLICKHOUSE_CLIENT --query "
    CREATE DICTIONARY IF NOT EXISTS ${CLICKHOUSE_DATABASE}.slow_dict
    (
        id UInt64,
        value String
    )
    PRIMARY KEY id
    SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(1) AS id, toString(1) AS value WHERE sleep(60) = 0 SETTINGS function_sleep_max_microseconds_per_block = 0'))
    LIFETIME(0)
    LAYOUT(HASHED())
"

# The load runs with the query that starts it, so its `sleep` is cancelled with that query only.
$CLICKHOUSE_CLIENT --query_id="$loader_query_id" --query "
    SELECT dictGet('${CLICKHOUSE_DATABASE}.slow_dict', 'value', toUInt64(1))
" >"$loader_output" 2>&1 &
loader_pid=$!

start=$EPOCHSECONDS
while [[ $(dictionary_status) != "LOADING" ]]; do
    if ! kill -0 "$loader_pid" 2>/dev/null || ((EPOCHSECONDS - start > 120)); then
        echo "The dictionary load did not start"
        cat "$loader_output"
        exit 0
    fi
    sleep 0.1
done

# This query only waits for the load.
$CLICKHOUSE_CLIENT --query_id="$query_id" --query "
    SELECT dictGet('${CLICKHOUSE_DATABASE}.slow_dict', 'value', toUInt64(1))
" >"$client_output" 2>&1 &
client_pid=$!

wait_for_query_to_start "$query_id" 120 "$client_pid"

# Use async KILL (without SYNC) to avoid blocking if propagation is slow.
$CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "KILL QUERY WHERE query_id = '$query_id'" >/dev/null

wait "$client_pid"
status=$(dictionary_status)

# The exception comes from the wait in `dictGet`, and the load still runs.
if grep -qF "Query was cancelled: In scope SELECT dictGet(" "$client_output" && [[ "$status" == "LOADING" ]]; then
    echo "OK"
else
    echo "status: $status"
    cat "$client_output"
fi
