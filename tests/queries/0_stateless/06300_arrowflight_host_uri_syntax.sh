#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build has no Arrow Flight

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# gRPC reads `%`, `?` and `#` in a target as URI syntax, so a host with them is rejected before <remote_url_allow_hosts>
# is checked. A plain host passes and fails to connect, as nothing listens.

# Prints the error code of the query.
function check()
{
    local output
    output=$($CLICKHOUSE_CLIENT --send_logs_level=fatal -q "$1" 2>&1)
    for code in BAD_ARGUMENTS ARROWFLIGHT_FETCH_SCHEMA_ERROR UNACCEPTABLE_URL; do
        if grep -q -F "($code)" <<< "$output"; then
            echo "$code"
            return
        fi
    done
    echo "unexpected output: $output"
}

check "SELECT * FROM arrowFlight('localhost%00.internal.corp:56789', 'ds')"
check "SELECT * FROM arrowFlight('localhost?x:56789', 'ds')"
check "SELECT * FROM arrowFlight('localhost#x:56789', 'ds')"
check "CREATE TABLE ${CLICKHOUSE_DATABASE}.t_af (x String) ENGINE = ArrowFlight('localhost%2Ecorp:56789', 'ds')"
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.t_af"

# Named collections are server-global, so the name is scoped to the test database.
NC="nc_arrowflight_host_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${NC}"
$CLICKHOUSE_CLIENT -q "CREATE NAMED COLLECTION ${NC} AS host = 'localhost?x', port = 56789, use_basic_authentication = false"
check "SELECT * FROM arrowFlight(${NC})"
$CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION ${NC}"

# A plain host name and an IPv6 address are accepted.
check "SELECT * FROM arrowFlight('localhost:56789', 'ds')"
check "SELECT * FROM arrowFlight('[::1]:56789', 'ds')"
