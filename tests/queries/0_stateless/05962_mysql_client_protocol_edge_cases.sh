#!/usr/bin/env bash
# Tags: no-fasttest, no-random-detach
# no-fasttest: the MySQL client is not built in the fast test
# Tag no-random-detach: a `MySQL` table keeps its connection in the pool of the table object and the test expects the
#   second query on the same connection; a reattached table opens a new connection, so every query is its first

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The MySQL client (`src/Common/mysqlxx`) talks to a fake server which answers with what a real server sends
# rarely or never: a switch of the authentication method, an error or a disconnect in the middle of a result,
# several results for one query, the compressed protocol with pieces of every kind, a value which does not fit
# into one packet, a request for a local file, packets which lie about their contents, a connection which is lost
# in a transaction, a handshake which cannot carry the database, a Unix socket in the abstract namespace.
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
# The server proper, a server which does not take the database in the handshake, a server which starts
# with a packet of the maximum size, and the Unix socket of the server proper.
read -r PORT PORT_WITHOUT_DATABASE PORT_OVERSIZED_GREETING SOCKET_NAME < "$PORT_FILE"

# Creates a table for a scenario. The connection stays in the pool of the table after a query.
function create()
{
    local scenario=$1 password=${2:-secret} settings=${3:-} columns=${4:-s Nullable(String)} port=${5:-$PORT}
    $CLICKHOUSE_CLIENT -q "
        DROP TABLE IF EXISTS t_${scenario};
        CREATE TABLE t_${scenario} (${columns})
        ENGINE = MySQL('127.0.0.1:${port}', 'db', 't', '${scenario}', '${password}')
        SETTINGS connection_max_tries = 1, connection_auto_close = 0, connection_pool_size = 1 ${settings}"
}

# Prints the result of a query, or what its error says.
function run()
{
    local output message
    output=$($CLICKHOUSE_CLIENT --send_logs_level=fatal -q "$1" 2>&1)
    if grep -q -F "Exception" <<< "$output"; then
        # The first of the known phrases: an error can quote another one as its cause.
        message=$(grep -o -m1 \
            -e "Query execution was interrupted" \
            -e "Lost connection to server during query" \
            -e "Lost connection to server at 'reading authorization packet'" \
            -e "The server has requested a local file, which is not supported" \
            -e "Received malformed packet" \
            -e "Got packet bigger than 'max_allowed_packet'" \
            -e "The connection was lost in the middle of a transaction" \
            -e "Authentication plugin '[a-z_]*' is not supported" \
            -e "Access denied: wrong answer to the scramble" \
            -e "Access denied: wrong answer to the second scramble" \
            -e "Access denied for user 'denied'" \
            -e "\`socket\` cannot be specified in a dictionary created with a DDL query" \
            <<< "$output" | head -1)
        echo "${message:-unexpected error: $output}"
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
# Before the server is authenticated, its packets cannot be large.
scenario oversized_auth
echo "--- oversized_greeting"
create oversized_greeting secret "" "" "$PORT_OVERSIZED_GREETING"
run "SELECT s FROM t_oversized_greeting"
# The database is selected with a command if the handshake cannot carry it.
echo "--- init_db"
create init_db secret "" "" "$PORT_WITHOUT_DATABASE"
run "SELECT s FROM t_init_db"

echo "--- a Unix socket in the abstract namespace"
# Only a dictionary defined in a server configuration file may set `socket`, see 05229_mysql_dictionary_socket.
$CLICKHOUSE_CLIENT -q "
    DROP DICTIONARY IF EXISTS d_socket;
    CREATE DICTIONARY d_socket (id UInt64, s String) PRIMARY KEY id
    SOURCE(MYSQL(HOST 'localhost' PORT 0 SOCKET '@${SOCKET_NAME}' USER 'dictionary' PASSWORD 'secret' DB 'db' TABLE 't'))
    LAYOUT(FLAT()) LIFETIME(0)"
run "SELECT dictGet('d_socket', 's', toUInt64(1)), dictGet('d_socket', 's', toUInt64(2))"

echo "--- the connection is used again"
scenario reuse
run "SELECT s FROM t_reuse"
# The second result of every query is skipped, and the connection stays usable.
scenario multi_result
run "SELECT s FROM t_multi_result"
# The server closes the connection after every query, and the client opens it again.
scenario close_after_query
run "SELECT s FROM t_close_after_query"

# An `INSERT` is a transaction. If its connection is lost, the rows are not sent over a new one,
# where nothing would roll them back.
echo "--- transaction_lost"
create transaction_lost
run "INSERT INTO t_transaction_lost VALUES ('a row')"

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
# The client must not answer a request for a local file or for a password in the clear,
# and must not send the rows of a transaction outside of it.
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
    DROP TABLE IF EXISTS t_oversized_auth;
    DROP TABLE IF EXISTS t_oversized_greeting;
    DROP TABLE IF EXISTS t_init_db;
    DROP TABLE IF EXISTS t_transaction_lost;
    DROP DICTIONARY IF EXISTS d_socket;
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
