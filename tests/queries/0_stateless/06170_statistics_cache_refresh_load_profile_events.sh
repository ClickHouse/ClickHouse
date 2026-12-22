#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Prints the server-wide counters of both profile events.
server_counters() {
    $CLICKHOUSE_CLIENT -q "
        SELECT sumIf(value, event = 'LoadedPartStatistics'), sumIf(value, event = 'LoadedPartStatisticsMicroseconds')
        FROM system.events"
}

active_parts() {
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active"
}

# An insert does not load statistics, it writes them.
insert_part() {
    $CLICKHOUSE_CLIENT --async_insert=0 --materialize_statistics_on_insert=1 --materialize_statistics_on_insert_max_table_size=0 \
        -q "INSERT INTO tab SELECT number, number FROM numbers(100)"
}

# Prints 1 once the server-wide counters grew by at least $1 loads since the values $2 and $3.
# Other tests raise the counters too, so the growth has no upper bound.
wait_for_loads() {
    local expected_loads=$1 loads_before=$2 microseconds_before=$3
    local loads microseconds
    for _ in $(seq 1 120); do
        read -r loads microseconds <<< "$(server_counters)"
        if ((loads - loads_before >= expected_loads && microseconds > microseconds_before)); then
            echo 1
            return
        fi
        sleep 0.5
    done
    echo 0
}

# First, disable the cache
$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS tab;
    CREATE TABLE tab (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY a SETTINGS auto_statistics_types = 'basic', refresh_statistics_interval = 0;
    SYSTEM STOP MERGES tab;
"

# Create three parts
insert_part
insert_part
insert_part

parts=$(active_parts)
read -r loads_before microseconds_before <<< "$(server_counters)"

# Enable the cache (starts the background refresh).
$CLICKHOUSE_CLIENT -q "ALTER TABLE tab MODIFY SETTING refresh_statistics_interval = 1"

echo "parts: $parts, refresh loads the statistics of all parts: $(wait_for_loads "$parts" "$loads_before" "$microseconds_before")"

# A new part invalidates the cache as a whole.
# The next refresh loads the statistics of all parts again, not only of the new part.
read -r loads_before microseconds_before <<< "$(server_counters)"

insert_part
parts=$(active_parts)

echo "parts: $parts, refresh after an insert loads the statistics of all parts again: $(wait_for_loads "$parts" "$loads_before" "$microseconds_before")"

$CLICKHOUSE_CLIENT -q "DROP TABLE tab"
