#!/usr/bin/env bash
# Tags: no-fasttest, no-openssl-fips
# no-fasttest: the MongoDB table function and dictionary source are not built in the Fast test build
# no-openssl-fips: SCRAM-SHA-1 hashes the password with MD5, which OpenSSL FIPS does not provide

# The MongoDB client of ClickHouse against a fake MongoDB deployment, see helpers/fake_mongodb_server.py:
# the handshake, the authentication, the conversion of every type of a document, cursors with several batches,
# the query that is pushed down, logical sessions, the choice of a server in a replica set and in a sharded cluster,
# and replies that a real server never sends.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

WORK_DIR="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}"
mkdir -p "$WORK_DIR"

SERVER_PIDS=()
cleanup()
{
    $CLICKHOUSE_CLIENT -q "DROP DICTIONARY IF EXISTS d_flat; DROP DICTIONARY IF EXISTS d_direct; DROP DICTIONARY IF EXISTS d_complex;"
    kill "${SERVER_PIDS[@]}" 2>/dev/null
    wait 2>/dev/null
    rm -rf "$WORK_DIR"
}
trap cleanup EXIT

# Starts a deployment with the name $1 and the further arguments, and reads its ports into PORTS.
start_deployment()
{
    local name=$1
    shift
    python3 "$CUR_DIR"/helpers/fake_mongodb_server.py --port-file "$WORK_DIR/$name.ports" --log "$WORK_DIR/$name.log" "$@" &
    SERVER_PIDS+=($!)
    for _ in $(seq 1 300); do
        [ -s "$WORK_DIR/$name.ports" ] && break
        sleep 0.1
    done
    mapfile -t PORTS < "$WORK_DIR/$name.ports"
}

# Prints the commands that the deployment $1 has received since the last call, optionally only those that match $2.
# The end of the session is a separate matter, see show_log_with_sessions.
show_log()
{
    grep -e "${2:-.}" "$WORK_DIR/$1.log" | grep -v '"endSessions"'
    : > "$WORK_DIR/$1.log"
}

# Prints everything that the deployment $1 has received, when it has received the end of $2 sessions.
show_log_with_sessions()
{
    for _ in $(seq 1 300); do
        [ "$(grep -c '"endSessions"' "$WORK_DIR/$1.log")" -ge "$2" ] && break
        sleep 0.1
    done
    cat "$WORK_DIR/$1.log"
    : > "$WORK_DIR/$1.log"
}

# Prints the name of the error of a failed query.
error_of()
{
    $CLICKHOUSE_CLIENT -q "$1" 2>&1 \
        | grep -o -m1 -E 'MEMORY_LIMIT_EXCEEDED|SOCKET_TIMEOUT|MONGODB_CANNOT_AUTHENTICATE|MONGODB_ERROR|ALL_CONNECTION_TRIES_FAILED|INCORRECT_DATA|VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE|CANNOT_READ_ALL_DATA|ATTEMPT_TO_READ_AFTER_EOF|NOT_IMPLEMENTED|BAD_ARGUMENTS|TYPE_MISMATCH|TOO_DEEP_RECURSION' \
        || echo 'no error'
}


start_deployment standalone
PORT=${PORTS[0]}

echo '--- The types'
$CLICKHOUSE_CLIENT -q "
    SELECT _id, double, string, document, array, nested_array, strings, hex(binary) AS binary, uuid, bool, date, nothing, int32, int64,
        decimal, timestamp, regex, undefined, number_as_string, missing, missing_with_default
    FROM mongodb('127.0.0.1:${PORT}', 'db', 'types', '', '', '
        _id String, double Float64, string String, document String, array Array(Int32), nested_array Array(Array(UInt8)),
        strings Array(String), binary String, uuid UUID, bool Bool, date DateTime64(3, ''UTC''), nothing Nullable(Int32),
        int32 Int32, int64 Int64, decimal String, timestamp String, regex String, undefined String, number_as_string UInt8,
        missing Nullable(String), missing_with_default Int8')
    SETTINGS session_timezone = 'UTC'
    FORMAT Vertical"
show_log standalone

echo '--- A value of another type is an error'
error_of "SELECT * FROM mongodb('127.0.0.1:${PORT}', 'db', 'types', '', '', 'document Int32')"
error_of "SELECT * FROM mongodb('127.0.0.1:${PORT}', 'db', 'types', '', '', 'double DateTime')"
error_of "SELECT * FROM mongodb('127.0.0.1:${PORT}', 'db', 'types', '', '', 'binary UUID')"
error_of "SELECT * FROM mongodb('127.0.0.1:${PORT}', 'db', 'types', '', '', 'array Array(Array(Int32))')"
error_of "SELECT * FROM mongodb('127.0.0.1:${PORT}', 'db', 'out_of_range', '', '', 'x Int64')"
error_of "SELECT * FROM mongodb('127.0.0.1:${PORT}', 'db', 'out_of_range', '', '', 'x UInt128')"
error_of "SELECT * FROM mongodb('127.0.0.1:${PORT}', 'db', 'out_of_range', '', '', 'x Int256')"
error_of "SELECT * FROM mongodb('127.0.0.1:${PORT}', 'db', 'large_double', '', '', 'x Int64')"
error_of "SELECT * FROM mongodb('127.0.0.1:${PORT}', 'db', 'large_double', '', '', 'y UInt128')"
error_of "SELECT * FROM mongodb('127.0.0.1:${PORT}', 'db', 'large_double', '', '', 'a Array(Int64)')"
$CLICKHOUSE_CLIENT -q "SELECT x FROM mongodb('127.0.0.1:${PORT}', 'db', 'out_of_range', '', '', 'x Float64')"
$CLICKHOUSE_CLIENT -q "SELECT x, y, z, a FROM mongodb('127.0.0.1:${PORT}', 'db', 'large_double', '', '', 'x UInt128, y Int128, z Int256, a Array(UInt256)')"
: > "$WORK_DIR/standalone.log"

echo '--- A cursor with several batches'
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(x), min(s), max(s) FROM mongodb('127.0.0.1:${PORT}', 'db', 'numbers', '', '', 'x Int32, s String')"
show_log standalone
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PORT}/db', 'empty', 'x Int32')"
: > "$WORK_DIR/standalone.log"

echo '--- A batch is released before the next one is received: 8 MB each, 14 MB allowed'
$CLICKHOUSE_CLIENT -q "SELECT count(), sum(x) FROM mongodb('127.0.0.1:${PORT}', 'db', 'large_batches', '', '', 'x Int32') SETTINGS max_memory_usage = 14000000, max_untracked_memory = 1, max_threads = 1"
: > "$WORK_DIR/standalone.log"

echo '--- A cursor that is not read to the end is closed'
$CLICKHOUSE_CLIENT -q "SELECT x FROM mongodb('127.0.0.1:${PORT}', 'db', 'numbers', '', '', 'x Int32') LIMIT 2 SETTINGS max_block_size = 2, max_threads = 1"
show_log standalone killCursors | sed -E 's/[0-9]{4,}/<cursor>/'

echo '--- The query that is pushed down'
$CLICKHOUSE_CLIENT -q "
    SELECT x FROM mongodb('127.0.0.1:${PORT}', 'db', 'numbers', '', '', 'x Int32, s String')
    WHERE x >= 3 AND s != 'row 5' ORDER BY x DESC LIMIT 3"
show_log standalone '"find"'

echo '--- Dictionaries'
$CLICKHOUSE_CLIENT -q "
    CREATE DICTIONARY d_flat (id UInt64, value String, number Int32) PRIMARY KEY id
    SOURCE(MONGODB(HOST '127.0.0.1' PORT ${PORT} DB 'db' COLLECTION 'dictionary')) LAYOUT(FLAT()) LIFETIME(0);
    CREATE DICTIONARY d_direct (id UInt64, value String) PRIMARY KEY id
    SOURCE(MONGODB(URI 'mongodb://127.0.0.1:${PORT}/db' COLLECTION 'dictionary')) LAYOUT(DIRECT());
    CREATE DICTIONARY d_complex (key String, number Int64, value String) PRIMARY KEY key, number
    SOURCE(MONGODB(HOST '127.0.0.1' PORT ${PORT} DB 'db' COLLECTION 'dictionary')) LAYOUT(COMPLEX_KEY_DIRECT());
    SELECT dictGet('d_flat', 'value', toUInt64(3)), dictGet('d_flat', 'number', toUInt64(4)), dictGet('d_flat', 'value', toUInt64(100));
    SELECT dictGet('d_direct', 'value', toUInt64(2));
    SELECT dictGet('d_complex', 'value', ('k1', toInt64(10)));
    SELECT dictHas('d_direct', toUInt64(2)), dictHas('d_direct', toUInt64(100)), dictGetOrNull('d_direct', 'value', toUInt64(100));
    SELECT dictGet('d_direct', 'value', number) FROM numbers(1, 3) ORDER BY number SETTINGS max_threads = 1;
    SELECT dictHas('d_complex', ('k1', toInt64(10))), dictHas('d_complex', ('k1', toInt64(20)));
"
show_log standalone '"find"'


start_deployment sessions
PORT=${PORTS[0]}

echo '--- A logical session: the cursor is continued in the session it was opened in, then the session is ended'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('127.0.0.1:${PORT}', 'db', 'numbers', '', '', 'x Int32')"
show_log_with_sessions sessions 1
echo '--- A server without sessions'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PORT}/db?appName=no_sessions', 'numbers', 'x Int32')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('127.0.0.1:${PORT}', 'db', 'empty', '', '', 'x Int32')"
show_log_with_sessions sessions 1
echo '--- A load balancer does not tell that it has sessions, and it has them'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PORT}/db?loadBalanced=true', 'numbers', 'x Int32')"
show_log_with_sessions sessions 1


start_deployment auth --auth
PORT=${PORTS[0]}

echo '--- Authentication'
for credentials in "'user', 'password'" "'old_user', 'old password'" "'three_steps', 'password'" "'unicode_user', 'pässwörd пароль'" "'a=b,c', 'password'"
do
    $CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('127.0.0.1:${PORT}', 'db', 'numbers', ${credentials}, 'x Int32')"
done
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('127.0.0.1:${PORT}', 'db', 'numbers', 'user', 'password', 'x Int32', 'authMechanism=SCRAM-SHA-1')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://user:password@127.0.0.1:${PORT}/db?authMechanism=SCRAM-SHA-256&authSource=admin', 'numbers', 'x Int32')"
show_log auth authenticated
echo '--- The PLAIN mechanism is always on the $external database'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://ldap_user:ldap%20password@127.0.0.1:${PORT}/db?authMechanism=PLAIN', 'numbers', 'x Int32')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://ldap_user:ldap%20password@127.0.0.1:${PORT}/db?authMechanism=PLAIN&authSource=admin', 'numbers', 'x Int32')"
show_log auth authenticated
error_of "SELECT count() FROM mongodb('mongodb://ldap_user:wrong@127.0.0.1:${PORT}/db?authMechanism=PLAIN', 'numbers', 'x Int32')"
echo '--- A message of the authentication conversation is not allowed to be long'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('127.0.0.1:${PORT}', 'db', 'numbers', 'long_payload', 'password', 'x Int32')" 2>&1 \
    | grep -o -m1 -E 'the server sent [0-9]+ bytes in the authentication conversation, which is more than 4096'

echo '--- Authentication failures'
error_of "SELECT count() FROM mongodb('127.0.0.1:${PORT}', 'db', 'numbers', 'user', 'wrong password', 'x Int32')"
error_of "SELECT count() FROM mongodb('127.0.0.1:${PORT}', 'db', 'numbers', 'nobody', 'password', 'x Int32')"
error_of "SELECT count() FROM mongodb('127.0.0.1:${PORT}', 'db', 'numbers', 'old_user', 'old password', 'x Int32', 'authMechanism=SCRAM-SHA-256')"
error_of "SELECT count() FROM mongodb('127.0.0.1:${PORT}', 'db', 'numbers', '', '', 'x Int32')"
$CLICKHOUSE_CLIENT --s3_allow_server_credentials_in_user_queries 1 \
    -q "SELECT count() FROM mongodb('mongodb://user@127.0.0.1:${PORT}/db?authMechanism=GSSAPI', 'numbers', 'x Int32')" 2>&1 | grep -o -m1 NOT_IMPLEMENTED


start_deployment replica_set --topology replica_set
PRIMARY=${PORTS[0]}
SECONDARY=${PORTS[1]}

echo '--- A replica set: the primary is found through the secondary'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${SECONDARY}/db?replicaSet=rs', 'numbers', 'x Int32')"
show_log replica_set '"find"'
echo '--- A replica set: an unreachable server in the list'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:1,127.0.0.1:${SECONDARY}/db', 'numbers', 'x Int32')"
show_log replica_set '"find"'
echo '--- A replica set: reading from the secondary'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PRIMARY}/db?replicaSet=rs&readPreference=secondary', 'numbers', 'x Int32')"
show_log replica_set '"find"'
echo '--- A replica set: tags'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${SECONDARY}/db?replicaSet=rs&readPreference=nearest&readPreferenceTags=role:missing&readPreferenceTags=role:primary', 'numbers', 'x Int32')"
show_log replica_set '"find"'
echo '--- A replica set: no secondary has the tag, so the primary is used'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${SECONDARY}/db?replicaSet=rs&readPreference=secondaryPreferred&readPreferenceTags=role:nothing', 'numbers', 'x Int32')"
show_log replica_set '"find"'
echo '--- A replica set: the secondary is too stale (the lag of 100 seconds plus the heartbeat interval of 60 seconds)'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${SECONDARY}/db?replicaSet=rs&readPreference=secondaryPreferred&maxStalenessSeconds=120', 'numbers', 'x Int32')"
show_log replica_set '"find"'
echo '--- A replica set: the secondary is fresh enough for a larger bound or a shorter heartbeat interval'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${SECONDARY}/db?replicaSet=rs&readPreference=secondaryPreferred&maxStalenessSeconds=200', 'numbers', 'x Int32')"
show_log replica_set '"find"'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${SECONDARY}/db?replicaSet=rs&readPreference=secondaryPreferred&maxStalenessSeconds=120&heartbeatFrequencyMS=10000', 'numbers', 'x Int32')"
show_log replica_set '"find"'
echo '--- A replica set: every server of the connection string is asked, however little time there is for the search'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:1,127.0.0.1:${PRIMARY}/db?replicaSet=rs&serverSelectionTimeoutMS=1', 'numbers', 'x Int32')"
show_log replica_set '"find"'
echo '--- A replica set: a direct connection to the secondary'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${SECONDARY}/db', 'numbers', 'x Int32')"
show_log replica_set '"find"'
echo '--- A replica set: the client does not check the bound on the staleness for a server that is addressed directly'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${SECONDARY}/db?replicaSet=rs&directConnection=true&readPreference=secondary&maxStalenessSeconds=90&heartbeatFrequencyMS=85000', 'numbers', 'x Int32')"
show_log replica_set '"find"'
echo '--- A replica set: no suitable server'
error_of "SELECT count() FROM mongodb('mongodb://127.0.0.1:${SECONDARY}/db?replicaSet=other', 'numbers', 'x Int32')"
error_of "SELECT count() FROM mongodb('mongodb://127.0.0.1:${SECONDARY}/db?replicaSet=rs&readPreference=secondary&readPreferenceTags=role:primary', 'numbers', 'x Int32')"
error_of "SELECT count() FROM mongodb('mongodb://127.0.0.1:${SECONDARY}/db?replicaSet=rs&readPreference=secondary&maxStalenessSeconds=10', 'numbers', 'x Int32')"
error_of "SELECT count() FROM mongodb('mongodb://127.0.0.1:${SECONDARY}/db?replicaSet=rs&readPreference=secondary&maxStalenessSeconds=90&heartbeatFrequencyMS=85000', 'numbers', 'x Int32')"


start_deployment two_primaries --topology two_primaries
FORMER=${PORTS[0]}
CURRENT=${PORTS[1]}

echo '--- A replica set with a former primary that still says that it is the primary: the one of the later election is used'
for seeds in "127.0.0.1:${FORMER}" "127.0.0.1:${FORMER},127.0.0.1:${CURRENT}" "127.0.0.1:${CURRENT},127.0.0.1:${FORMER}"
do
    for options in "" "&readPreference=primaryPreferred" "&readPreference=secondaryPreferred" "&readPreference=nearest" "&appName=old_wire"
    do
        $CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://${seeds}/db?replicaSet=rs${options}', 'numbers', 'x Int32')" > /dev/null
        show_log two_primaries '"find"' | grep -o '"server": "[a-z_]*"'
    done
done | sort | uniq -c | sed -E 's/^ +//'


start_deployment removed_member --topology removed_member
PRIMARY=${PORTS[0]}
REMOVED=${PORTS[1]}

echo '--- A server that was removed from the replica set still says that it is a secondary: it is not read from'
for seeds in "127.0.0.1:${PRIMARY},127.0.0.1:${REMOVED}" "127.0.0.1:${REMOVED},127.0.0.1:${PRIMARY}" "127.0.0.1:${REMOVED}"
do
    for mode in secondaryPreferred nearest primaryPreferred
    do
        $CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://${seeds}/db?replicaSet=rs&readPreference=${mode}', 'numbers', 'x Int32')" > /dev/null
        show_log removed_member '"find"' | grep -o '"server": "[a-z_]*"'
    done
done | sort | uniq -c | sed -E 's/^ +//'
error_of "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PRIMARY},127.0.0.1:${REMOVED}/db?replicaSet=rs&readPreference=secondary', 'numbers', 'x Int32')"


start_deployment sharded --topology sharded
PORT=${PORTS[0]}

echo '--- A sharded cluster: the router gets the read preference'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:1,127.0.0.1:${PORT}/db?readPreference=secondaryPreferred&maxStalenessSeconds=120', 'numbers', 'x Int32')"
show_log sharded '"find"'
echo '--- A sharded cluster: the router checks the bound on the staleness itself'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PORT}/db?readPreference=secondaryPreferred&maxStalenessSeconds=90&heartbeatFrequencyMS=85000', 'numbers', 'x Int32')"
show_log sharded '"find"'
error_of "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PORT}/db?replicaSet=rs', 'numbers', 'x Int32')"


# This deployment listens on all addresses, so that it can name itself by an endless list of loopback addresses.
start_deployment misbehaving --host 0.0.0.0
PORT=${PORTS[0]}

echo '--- What this client does not support'
error_of "SELECT * FROM mongodb('mongodb+srv://cluster.example.com/db', 'numbers', 'x Int32')"
error_of "SELECT * FROM mongodb('mongodb://%2Ftmp%2Fmongodb-27017.sock/db', 'numbers', 'x Int32')"
error_of "SELECT * FROM mongodb('mongodb://127.0.0.1:${PORT}', 'numbers', 'x Int32')"

echo '--- A single server with directConnection=false'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PORT}/db?directConnection=false', 'numbers', 'x Int32')"

echo '--- The search for a server is bounded'
error_of "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PORT}/db?replicaSet=rs&appName=many_members', 'numbers', 'x Int32')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PORT}/db?replicaSet=rs&appName=endless_discovery', 'numbers', 'x Int32')" 2>&1 \
    | grep -o -m1 -E 'ALL_CONNECTION_TRIES_FAILED|the search is stopped after 100 servers' | sort -u

echo '--- With serverSelectionTryOnce=false the search is repeated, but it does not begin after serverSelectionTimeoutMS'
error_of "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PORT}/db?replicaSet=rs&serverSelectionTryOnce=false&serverSelectionTimeoutMS=100&appName=election_1', 'numbers', 'x Int32')"
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PORT}/db?replicaSet=rs&serverSelectionTryOnce=false&serverSelectionTimeoutMS=30000&appName=election_2', 'numbers', 'x Int32')"

echo '--- The flag of success of the handshake has to be a number or a boolean'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PORT}/db?appName=ok_is_a_string', 'numbers', 'x Int32')" 2>&1 \
    | grep -o -m1 'refused the handshake'

echo '--- The numbers of the handshake are integers'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PORT}/db?appName=fractional_version', 'numbers', 'x Int32')" 2>&1 \
    | grep -o -m1 "BSON element 'maxWireVersion' has value 21.5, which is not an integer"

echo '--- The handshake is not allowed to have long lists and names'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PORT}/db?replicaSet=rs&appName=long_host_name', 'numbers', 'x Int32')" 2>&1 \
    | grep -o -m1 'The handshake has a host name of [0-9]* bytes'
$CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('mongodb://127.0.0.1:${PORT}/db?replicaSet=rs&appName=many_tags', 'numbers', 'x Int32')" 2>&1 \
    | grep -o -m1 'The handshake lists more than 100 tags'

echo '--- Replies that a real server does not send'
for collection in server_error ok_is_a_string malformed_document unterminated_document not_a_document malformed_field deeply_nested no_cursor \
    wrong_response_to unknown_flag huge_message negative_size truncated_message unknown_operation no_body unknown_collection
do
    echo "$collection: $(error_of "SELECT * FROM mongodb('127.0.0.1:${PORT}', 'db', '${collection}', '', '', 'x String')")"
done
echo "empty_batches: $($CLICKHOUSE_CLIENT -q "SELECT count() FROM mongodb('127.0.0.1:${PORT}', 'db', 'empty_batches', '', '', 'x String')")"

echo '--- The timeout is for the whole reply: one that comes in pieces during 1.8 seconds'
error_of "SELECT x FROM mongodb('mongodb://127.0.0.1:${PORT}/db?socketTimeoutMS=1000', 'slow_reply', 'x Int32')"
$CLICKHOUSE_CLIENT -q "SELECT x FROM mongodb('mongodb://127.0.0.1:${PORT}/db?socketTimeoutMS=30000', 'slow_reply', 'x Int32')"

echo '--- The memory for a reply is under the memory limit of the query: 40 MB are refused before they are read'
error_of "SELECT * FROM mongodb('127.0.0.1:${PORT}', 'db', 'large_announced_message', '', '', 'x String') SETTINGS max_memory_usage = 10000000"
error_of "SELECT * FROM mongodb('127.0.0.1:${PORT}', 'db', 'large_announced_message', '', '', 'x String') SETTINGS max_memory_usage = 1000000000"
$CLICKHOUSE_CLIENT -q "SELECT 'the server is alive'"
