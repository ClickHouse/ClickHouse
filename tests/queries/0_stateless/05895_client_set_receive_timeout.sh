#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The client's own timeout to wait for the server must be extended by `receive_timeout` changed by `SET`
# and by the query `SETTINGS` clause, not only the value from the command line.
# https://github.com/ClickHouse/ClickHouse/issues/4831
# A huge `interactive_delay` stops the server from sending progress packets while the query runs,
# so the client waits for the whole duration of `sleep`, as it does for e.g. a long `OPTIMIZE`.

CLIENT="$CLICKHOUSE_CLIENT --receive_timeout 1 --interactive_delay 1000000000"

# A loaded server (e.g. with sanitizers) can be slower than a short limit, e.g. reply to `SET` itself after more
# than 1 second. Repeat a query while it fails with the given marker of a slow server: a client that does not
# extend its limit, or truncates it, fails without the marker.
function query_retry_while()
{
    local marker="$1" query="$2" output
    for _ in {1..5}
    do
        output=$($CLIENT --query "$query" 2>&1) && break
        [[ "$output" == *"$marker"* ]] || break
    done
    echo "$output"
}

echo "SET"
query_retry_while $'timeout is 1 seconds.\n(query: SET ' "SET receive_timeout = 60; SELECT sleep(1.5)"

echo "SETTINGS"
$CLIENT --query "SELECT sleep(1.5) SETTINGS receive_timeout = 60"

# The value from the `SETTINGS` clause applies only to its query, then the client waits for 1 second again.
echo "SETTINGS then default"
$CLIENT --query "SELECT sleep(1.5) SETTINGS receive_timeout = 60; SELECT sleep(2)" 2>&1 | grep -o -m1 "Timeout exceeded while receiving data from server"

# Zero means no limit, as for the socket timeouts.
echo "zero"
$CLIENT --query "SELECT sleep(1.5) SETTINGS receive_timeout = 0"
query_retry_while $'timeout is 1 seconds.\n(query: SET ' "SET receive_timeout = 0; SELECT sleep(1.5)"

# The fractional part of the timeout is not truncated.
echo "fractional"
query_retry_while "timeout is 1.95 seconds" "SELECT sleep(1.2) SETTINGS receive_timeout = 1.95"

# A smaller value does not shorten the client's own timeout: it is often meant only for the connections
# the server opens for the query, e.g. in `remote`.
echo "smaller"
$CLICKHOUSE_CLIENT --receive_timeout 60 --interactive_delay 1000000000 --query "SET receive_timeout = 1; SELECT sleep(1.5)"
