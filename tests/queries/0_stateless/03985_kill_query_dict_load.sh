#!/usr/bin/env bash
# Tags: no-fasttest, no-sanitizers-lsan, long
# Test that KILL QUERY works for queries blocked on dictionary loading.
# Ref: https://github.com/ClickHouse/ClickHouse/issues/97559

CURDIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CURDIR"/../shell_config.sh

query_id="kill_query_dict_load_${CLICKHOUSE_DATABASE}_$RANDOM"
client_output="${CLICKHOUSE_TMP}/kill_query_dict_load_${CLICKHOUSE_DATABASE}_$RANDOM.out"

# Create a dictionary whose source query sleeps for 30 seconds, so loading it blocks until KILL QUERY.
$CLICKHOUSE_CLIENT --query "
    CREATE DICTIONARY IF NOT EXISTS ${CLICKHOUSE_DATABASE}.slow_dict
    (
        id UInt64,
        value String
    )
    PRIMARY KEY id
    SOURCE(CLICKHOUSE(QUERY 'SELECT toUInt64(1) AS id, toString(1) AS value WHERE sleep(30) = 0 SETTINGS function_sleep_max_microseconds_per_block = 0'))
    LIFETIME(0)
    LAYOUT(HASHED())
"

# This query will block waiting for the dictionary to load.
$CLICKHOUSE_CLIENT --query_id="$query_id" --query "
    SELECT dictGet('${CLICKHOUSE_DATABASE}.slow_dict', 'value', toUInt64(1))
" >"$client_output" 2>&1 &
client_pid=$!

wait_for_query_to_start "$query_id" 120 "$client_pid"

# Use async KILL (without SYNC) to avoid blocking if propagation is slow.
$CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "KILL QUERY WHERE query_id = '$query_id'" >/dev/null

wait

$CLICKHOUSE_CURL -sS "$CLICKHOUSE_URL" -d "DROP DICTIONARY IF EXISTS ${CLICKHOUSE_DATABASE}.slow_dict"

if grep -qF "QUERY_WAS_CANCELLED" "$client_output"; then
    echo "OK"
else
    cat "$client_output"
fi
rm -f "$client_output"
