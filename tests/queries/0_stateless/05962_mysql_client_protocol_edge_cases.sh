#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: the MySQL client is not built in the fast test

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The MySQL client (`src/Common/mysqlxx`) talks to a fake server which answers with what a real server sends
# rarely or never: a switch of the authentication method, an error or a disconnect in the middle of a result,
# several results for one query, the compressed protocol with pieces of every kind, a value which does not fit
# into one packet, a request for a local file, packets which lie about their contents.
# The name of the user selects the scenario, see `helpers/fake_mysql_server.py`.

# The names are unique per run, so that concurrent runs of this test do not interfere.
PORT_FILE="${CLICKHOUSE_TMP}/05962_fake_mysql_${CLICKHOUSE_DATABASE}.port"
LOG_FILE="${CLICKHOUSE_TMP}/05962_fake_mysql_${CLICKHOUSE_DATABASE}.log"
rm -f "$PORT_FILE" "$LOG_FILE"

python3 "$CUR_DIR"/helpers/fake_mysql_server.py "$PORT_FILE" > "$LOG_FILE" 2>&1 &
SERVER_PID=$!
# shellcheck disable=SC2064
trap "kill $SERVER_PID 2>/dev/null; rm -f '$PORT_FILE' '$LOG_FILE'" EXIT

for _ in {1..300}; do
    [ -s "$PORT_FILE" ] && break
    sleep 0.1
done
PORT=$(cat "$PORT_FILE")

# Creates a table for a scenario. The connection stays in the pool of the table after a query.
function create()
{
    local scenario=$1 password=${2:-secret} settings=${3:-} columns=${4:-s Nullable(String)}
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS t_${scenario};
        CREATE TABLE t_${scenario} (${columns})
        ENGINE = MySQL('127.0.0.1:${PORT}', 'db', 't', '${scenario}', '${password}')
        SETTINGS connection_max_tries = 1, connection_auto_close = 0, connection_pool_size = 1 ${settings}"
}

# Prints the result of a query, or what its error says.
function run()
{
    local output
    output=$($CLICKHOUSE_CLIENT --send_logs_level=fatal -q "$1" 2>&1)
    if grep -q -F "Exception" <<< "$output"; then
        grep -o -m1 \
            -e "Query execution was interrupted" \
            -e "Lost connection to server during query" \
            -e "Lost connection to server at 'reading authorization packet'" \
            -e "The server has requested a local file, which is not supported" \
            -e "Received malformed packet" \
            -e "Authentication plugin '[a-z_]*' is not supported" \
            -e "Access denied: wrong answer to the scramble" \
            -e "Access denied: wrong answer to the second scramble" \
            -e "Access denied for user 'denied'" \
            <<< "$output" || echo "unexpected error: $output"
    else
        echo "$output"
    fi
}

function scenario()
{
    echo "--- $1"
    create "$@"
    run "SELECT s FROM t_$1"
}

scenario rows

echo "--- authentication"
scenario check_password
scenario check_password wrong
scenario switch_to_native
scenario switch_to_native wrong
scenario switch_to_unknown
scenario switch_to_clear_password
scenario denied
scenario disconnect_in_auth

echo "--- the connection is used again"
scenario reuse
run "SELECT s FROM t_reuse"
# The second result of every query is skipped, and the connection stays usable.
scenario multi_result
run "SELECT s FROM t_multi_result"
# The server closes the connection after every query, and the client opens it again.
scenario close_after_query
run "SELECT s FROM t_close_after_query"

echo "--- failures in the middle of a result"
scenario error_in_result
scenario disconnect_in_result

echo "--- malformed packets"
scenario local_infile
scenario truncated_row
echo "--- missing_value"
create missing_value secret "" "s Nullable(String), t Nullable(String)"
run "SELECT s, t FROM t_missing_value"
scenario too_many_columns
scenario empty_packet

echo "--- large packets"
# `repeat` takes at most a million repetitions, so the long values are built in two steps.
create long_value
run "SELECT length(s), s = repeat(repeat('x', 10000), 2000), s = 'after' FROM t_long_value"
create boundary
run "SELECT length(s), s = concat(repeat(repeat('y', 4096), 4095), repeat('y', 4091)), s = 'after' FROM t_boundary"
create compressed secret ", enable_compression = 1"
run "SELECT length(s), s = repeat(repeat('x', 10000), 2000), s = 'after' FROM t_compressed"

echo "--- what the server has seen"
# The client must not answer a request for a local file or for a password in the clear.
# A query which fails at its start is also followed by `KILL QUERY` over another connection, which the server
# answers in the same way, so the line can be there twice.
sort -u "$LOG_FILE"

$CLICKHOUSE_CLIENT -q "
    DROP TABLE IF EXISTS t_rows;
    DROP TABLE IF EXISTS t_check_password;
    DROP TABLE IF EXISTS t_switch_to_native;
    DROP TABLE IF EXISTS t_switch_to_unknown;
    DROP TABLE IF EXISTS t_switch_to_clear_password;
    DROP TABLE IF EXISTS t_denied;
    DROP TABLE IF EXISTS t_disconnect_in_auth;
    DROP TABLE IF EXISTS t_reuse;
    DROP TABLE IF EXISTS t_multi_result;
    DROP TABLE IF EXISTS t_close_after_query;
    DROP TABLE IF EXISTS t_error_in_result;
    DROP TABLE IF EXISTS t_disconnect_in_result;
    DROP TABLE IF EXISTS t_local_infile;
    DROP TABLE IF EXISTS t_truncated_row;
    DROP TABLE IF EXISTS t_missing_value;
    DROP TABLE IF EXISTS t_too_many_columns;
    DROP TABLE IF EXISTS t_empty_packet;
    DROP TABLE IF EXISTS t_long_value;
    DROP TABLE IF EXISTS t_boundary;
    DROP TABLE IF EXISTS t_compressed;
"
