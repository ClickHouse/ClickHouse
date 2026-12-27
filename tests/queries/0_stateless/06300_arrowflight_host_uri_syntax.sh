#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the fast test build has no Arrow Flight

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# gRPC reads `%`, `?` and `#` in a target as URI syntax, so a host with them is rejected when connecting.
# A plain host passes and fails to connect, as nothing listens.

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
# A stored table with such a host still loads; only reading or writing it is refused.
$CLICKHOUSE_CLIENT -q "DROP TABLE IF EXISTS ${CLICKHOUSE_DATABASE}.t_af"
$CLICKHOUSE_CLIENT -q "CREATE TABLE ${CLICKHOUSE_DATABASE}.t_af (x String) ENGINE = ArrowFlight('localhost%2Ecorp:56789', 'ds')"
check "SELECT * FROM ${CLICKHOUSE_DATABASE}.t_af"
check "INSERT INTO ${CLICKHOUSE_DATABASE}.t_af SELECT 'a'"
$CLICKHOUSE_CLIENT -q "DETACH TABLE ${CLICKHOUSE_DATABASE}.t_af"
$CLICKHOUSE_CLIENT -q "ATTACH TABLE ${CLICKHOUSE_DATABASE}.t_af"
$CLICKHOUSE_CLIENT -q "SELECT name FROM system.tables WHERE database = '${CLICKHOUSE_DATABASE}' AND name = 't_af'"
check "SELECT * FROM ${CLICKHOUSE_DATABASE}.t_af"
$CLICKHOUSE_CLIENT -q "DROP TABLE ${CLICKHOUSE_DATABASE}.t_af"

# Named collections are server-global, so the name is scoped to the test database.
NC="nc_arrowflight_host_${CLICKHOUSE_DATABASE}"
$CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION IF EXISTS ${NC}"
$CLICKHOUSE_CLIENT -q "CREATE NAMED COLLECTION ${NC} AS host = 'localhost?x', port = 56789, use_basic_authentication = false"
check "SELECT * FROM arrowFlight(${NC})"
$CLICKHOUSE_CLIENT -q "DROP NAMED COLLECTION ${NC}"

# A plain host name and an IPv6 address are accepted.
check "SELECT * FROM arrowFlight('localhost:56789', 'ds')"
check "SELECT * FROM arrowFlight('[::1]:56789', 'ds')"
