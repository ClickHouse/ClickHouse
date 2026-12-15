#!/usr/bin/env bash

# The reconnections to the peer are logged, and only the outcome of the queries is checked.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=fatal

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A remote server can report arbitrarily large numbers in its `ProfileEvents` and `Progress` packets.
# What a quota is charged with from them saturates instead of wrapping around, so that the quota does
# not get under its limit again.
#
# The remote server here is a script that speaks just enough of the native protocol: it answers the
# handshake and then, whatever it is asked for, sends the packets of a scenario and the end of the
# stream. The name of the user selects the scenario.

PEER_SCRIPT="${CLICKHOUSE_TMP}/06168_peer_${CLICKHOUSE_DATABASE}.py"
PEER_PORT_FILE="${CLICKHOUSE_TMP}/06168_peer_${CLICKHOUSE_DATABASE}.port"

rm -f "$PEER_PORT_FILE"

cat > "$PEER_SCRIPT" <<'EOF'
import os
import socket
import struct
import sys
import threading

port_file = sys.argv[1]

# The packets of the server.
HELLO = 0
PROGRESS = 3
END_OF_STREAM = 5
PROFILE_EVENTS = 14

# `ProfileEvents` carry increments since this revision of the protocol.
REVISION = 54451

MAX_INT64 = 2**63 - 1
MAX_UINT64 = 2**64 - 1


def varuint(value):
    result = bytearray()
    while value >= 0x80:
        result.append((value & 0x7F) | 0x80)
        value >>= 7
    result.append(value)
    return bytes(result)


def string(value):
    return varuint(len(value)) + value


def hello():
    packet = varuint(HELLO)
    packet += string(b"FakePeer")
    packet += varuint(21) + varuint(12) + varuint(REVISION)
    packet += string(b"UTC")
    packet += string(b"fake_peer")
    packet += varuint(0)
    return packet


def profile_events(name, value):
    columns = [
        (b"host_name", b"String", string(b"fake_peer")),
        (b"current_time", b"DateTime", struct.pack("<I", 0)),
        (b"thread_id", b"UInt64", struct.pack("<Q", 0)),
        (b"type", b"Enum8('increment' = 1, 'gauge' = 2)", struct.pack("<b", 1)),
        (b"name", b"String", string(name)),
        (b"value", b"Int64", struct.pack("<q", value)),
    ]
    packet = varuint(PROFILE_EVENTS)
    # The name of an external table, it is always empty.
    packet += string(b"")
    # The block info: is_overflows = 0, bucket_num = -1.
    packet += varuint(1) + b"\x00" + varuint(2) + struct.pack("<i", -1) + varuint(0)
    # The number of the columns and of the rows.
    packet += varuint(len(columns)) + varuint(1)
    for column_name, type_name, data in columns:
        packet += string(column_name) + string(type_name) + data
    return packet


def progress(read_rows, read_bytes):
    # read_rows, read_bytes, total_rows_to_read, written_rows, written_bytes.
    return varuint(PROGRESS) + varuint(read_rows) + varuint(read_bytes) + varuint(0) + varuint(0) + varuint(0)


# The user name -> the packets.
SCENARIOS = {
    "honest": [profile_events(b"Query", 1)],
    # Each increment is valid on its own, and their sum is 2^64 - 1.
    "wrap": [profile_events(b"Query", MAX_INT64), profile_events(b"Query", MAX_INT64), profile_events(b"Query", 1)],
    "near_max": [profile_events(b"Query", MAX_INT64), profile_events(b"Query", MAX_INT64)],
    "read_rows": [progress(MAX_UINT64, 1)],
    "read_rows_split": [progress(MAX_UINT64, 1), progress(1, 1)],
    "read_bytes": [progress(1, MAX_UINT64)],
    "read_bytes_split": [progress(1, MAX_UINT64), progress(1, 1)],
}


def read_exactly(reader, size):
    data = reader.read(size)
    if len(data) != size:
        raise EOFError
    return data


def read_varuint(reader):
    result = 0
    shift = 0
    while True:
        byte = read_exactly(reader, 1)[0]
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result
        shift += 7


def read_string(reader):
    return read_exactly(reader, read_varuint(reader))


def serve(connection):
    try:
        reader = connection.makefile("rb")

        # The hello of the client: the type of the packet, the name and the version of the client,
        # the default database, the user and the password.
        read_varuint(reader)
        read_string(reader)
        for _ in range(3):
            read_varuint(reader)
        read_string(reader)
        packets = SCENARIOS[read_string(reader).decode()]
        read_string(reader)

        connection.sendall(hello())

        # The answer does not depend on the query, so it is sent as soon as the query begins to arrive.
        read_exactly(reader, 1)
        connection.sendall(b"".join(packets) + varuint(END_OF_STREAM))

        # The other side keeps the connection, so it must see its end at once when it reuses it.
        connection.shutdown(socket.SHUT_WR)
        while reader.read(65536):
            pass
    except (OSError, EOFError, KeyError):
        pass
    finally:
        connection.close()


listener = socket.socket()
listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
listener.bind(("127.0.0.1", 0))
listener.listen(16)

with open(port_file + ".tmp", "w") as f:
    f.write(str(listener.getsockname()[1]))
os.rename(port_file + ".tmp", port_file)

while True:
    connection, _ = listener.accept()
    threading.Thread(target=serve, args=(connection,), daemon=True).start()
EOF

python3 "$PEER_SCRIPT" "$PEER_PORT_FILE" &
PEER_PID=$!

# Quotas and users are server-global entities, so scope the names to this test's database.
U="u_06168_${CLICKHOUSE_DATABASE}"
Q="q_06168_${CLICKHOUSE_DATABASE}"

cleanup()
{
    kill $PEER_PID 2>/dev/null
    rm -f "$PEER_SCRIPT" "$PEER_PORT_FILE"
    for i in {1..13}; do
        ${CLICKHOUSE_CLIENT} -q "DROP QUOTA IF EXISTS ${Q}_$i"
        ${CLICKHOUSE_CLIENT} -q "DROP USER IF EXISTS ${U}_$i"
    done
}
trap cleanup EXIT

for _ in {1..300}; do
    [ -s "$PEER_PORT_FILE" ] && break
    sleep 0.1
done

PEER_PORT=$(cat "$PEER_PORT_FILE")

# The structure of the tables is specified, so that the server does not ask the peer for it, and
# the remote table is a table function, so that the server does not ask for its status either.
for scenario in honest wrap near_max read_rows read_rows_split read_bytes read_bytes_split; do
    echo "CREATE TABLE peer_${scenario} (x UInt8)
        AS remote('127.0.0.1:${PEER_PORT}', view(SELECT 1 AS x), '${scenario}');"
done | $CLICKHOUSE_CLIENT

$CLICKHOUSE_CLIENT -q "CREATE DICTIONARY dict_peer_read_rows (id UInt64, x UInt8) PRIMARY KEY id
    SOURCE(CLICKHOUSE(HOST '127.0.0.1' PORT ${PEER_PORT} USER 'read_rows' DB '${CLICKHOUSE_DATABASE}' TABLE 'peer_source'))
    LAYOUT(FLAT()) LIFETIME(0)"

$CLICKHOUSE_CLIENT -n -q "
    CREATE TABLE insert_src (k UInt8) ENGINE = MergeTree ORDER BY k;
    CREATE TABLE insert_dst (k UInt8) ENGINE = MergeTree ORDER BY k;
    CREATE MATERIALIZED VIEW insert_mv TO insert_dst
        AS SELECT k FROM insert_src WHERE k IN (SELECT x FROM ${CLICKHOUSE_DATABASE}.peer_read_rows);"

# $1: the case, $2: the limits of its quota.
# The test profile limits the rows and bytes to read, which would refuse the queries of the peer before the quota does.
create_user()
{
    ${CLICKHOUSE_CLIENT} -q "CREATE USER ${U}_$1
        SETTINGS max_rows_to_read = 0, max_bytes_to_read = 0, max_rows_to_read_leaf = 0, max_bytes_to_read_leaf = 0"
    ${CLICKHOUSE_CLIENT} -q "GRANT CREATE TEMPORARY TABLE, REMOTE ON *.* TO ${U}_$1"
    ${CLICKHOUSE_CLIENT} -q "GRANT SELECT ON ${CLICKHOUSE_DATABASE}.* TO ${U}_$1"
    ${CLICKHOUSE_CLIENT} -q "CREATE QUOTA ${Q}_$1 FOR INTERVAL 100 year MAX $2 TO ${U}_$1"
}

# $1: the case, $2: the query, which must succeed.
query()
{
    ${CLICKHOUSE_CLIENT} --user "${U}_$1" -q "$2" > /dev/null
}

# $1: the case, $2: the query, which must be refused.
refused_query()
{
    ${CLICKHOUSE_CLIENT} --user "${U}_$1" -q "$2" 2>&1 | grep -o -m1 "QUOTA_EXCEEDED"
}

# $1: the case, $2: the columns of the usage of its quota.
usage()
{
    ${CLICKHOUSE_CLIENT} -q "SELECT $2 FROM system.quotas_usage WHERE quota_name = '${Q}_$1'"
}

QUERY_USAGE="profile_events['Query'], max_profile_events['Query']"
READ_ROWS_USAGE="read_rows, max_read_rows"
SELECTED_ROWS_USAGE="profile_events['SelectedRows'], max_profile_events['SelectedRows']"
READ_BYTES_USAGE="read_bytes, max_read_bytes"
SELECTED_BYTES_USAGE="profile_events['SelectedBytes'], max_profile_events['SelectedBytes']"

echo "-- 1: an honest peer: the local and the remote query are charged"
create_user 1 "Query = 1"
query 1 "SELECT * FROM peer_honest"
usage 1 "$QUERY_USAGE"
refused_query 1 "SELECT * FROM peer_honest"

echo "-- 2: the remote increments added to the local one wrap around"
create_user 2 "Query = 1"
query 2 "SELECT * FROM peer_wrap"
usage 2 "$QUERY_USAGE"
refused_query 2 "SELECT * FROM peer_wrap"

echo "-- 3: what a query is charged with, added to the usage, wraps around"
create_user 3 "Query = 10"
query 3 "SELECT * FROM peer_honest"
usage 3 "$QUERY_USAGE"
query 3 "SELECT * FROM peer_near_max"
usage 3 "$QUERY_USAGE"
refused_query 3 "SELECT * FROM peer_honest"

echo "-- 4: the increments of one peer added to those of another wrap around"
create_user 4 "Query = 1"
query 4 "SELECT * FROM peer_honest UNION ALL SELECT * FROM peer_wrap"
usage 4 "$QUERY_USAGE"
refused_query 4 "SELECT * FROM peer_honest"

echo "-- 5: the rows read by a peer, added to the usage, wrap around"
create_user 5 "read_rows = 100"
query 5 "SELECT sum(number) FROM numbers(60)"
usage 5 "$READ_ROWS_USAGE"
refused_query 5 "SELECT * FROM peer_read_rows"
usage 5 "$READ_ROWS_USAGE"
refused_query 5 "SELECT sum(number) FROM numbers(30)"

echo "-- 6: the rows of two progress packets of a peer wrap around"
create_user 6 "read_rows = 100"
query 6 "SELECT sum(number) FROM numbers(60)"
refused_query 6 "SELECT * FROM peer_read_rows_split"
usage 6 "$READ_ROWS_USAGE"

echo "-- 7: the rows read by a peer, added to the rows read locally in the same query, wrap around"
create_user 7 "SelectedRows = 100"
query 7 "SELECT sum(number) FROM (SELECT number FROM numbers(60) UNION ALL SELECT x FROM peer_read_rows)"
usage 7 "$SELECTED_ROWS_USAGE"
refused_query 7 "SELECT sum(number) FROM numbers(1)"

echo "-- 8: the bytes of two progress packets of a peer wrap around"
create_user 8 "read_bytes = 1000"
query 8 "SELECT sum(number) FROM numbers(60)"
refused_query 8 "SELECT * FROM peer_read_bytes_split"
usage 8 "$READ_BYTES_USAGE"

echo "-- 9: the bytes read by a peer, added to the bytes read locally in the same query, wrap around"
create_user 9 "SelectedBytes = 1000"
query 9 "SELECT sum(number) FROM (SELECT number FROM numbers(60) UNION ALL SELECT x FROM peer_read_bytes)"
usage 9 "$SELECTED_BYTES_USAGE"
refused_query 9 "SELECT sum(number) FROM numbers(1)"

echo "-- 10: the rows read by a peer while a dictionary is loaded for a query, added to the rows read by the query, wrap around"
create_user 10 "SelectedRows = 100"
${CLICKHOUSE_CLIENT} -q "GRANT dictGet ON ${CLICKHOUSE_DATABASE}.dict_peer_read_rows TO ${U}_10"
query 10 "SELECT sum(number + dictGetOrDefault('${CLICKHOUSE_DATABASE}.dict_peer_read_rows', 'x', number, 0)) FROM numbers(60)"
usage 10 "$SELECTED_ROWS_USAGE"
refused_query 10 "SELECT sum(number) FROM numbers(1)"

# In the last three cases the peer is queried by an intermediate server, which is this server reached
# over TCP (`prefer_localhost_replica = 0`). In the first two, it sends its progress once, at the end of the query.
# The intermediate server runs as `default`, with credentials from a cluster of the server configuration: with
# `remote` it would have to run as the user of the query (a connection of the server to itself is refused when it
# authenticates as another user), and would charge the quota itself.

echo "-- 11: the rows read by a peer, added by an intermediate server to the rows it read itself, wrap around"
create_user 11 "read_rows = 100"
refused_query 11 "SELECT sum(number) FROM cluster('test_shard_localhost',
    view(SELECT number FROM numbers(60) UNION ALL SELECT x FROM ${CLICKHOUSE_DATABASE}.peer_read_rows))
    SETTINGS interactive_delay = 1000000000, prefer_localhost_replica = 0"
usage 11 "$READ_ROWS_USAGE"
refused_query 11 "SELECT sum(number) FROM numbers(1)"

echo "-- 12: the bytes read by a peer, added by an intermediate server to the bytes it read itself, wrap around"
create_user 12 "read_bytes = 1000"
refused_query 12 "SELECT sum(number) FROM cluster('test_shard_localhost',
    view(SELECT number FROM numbers(60) UNION ALL SELECT x FROM ${CLICKHOUSE_DATABASE}.peer_read_bytes))
    SETTINGS interactive_delay = 1000000000, prefer_localhost_replica = 0"
usage 12 "$READ_BYTES_USAGE"
refused_query 12 "SELECT sum(number) FROM numbers(1)"

echo "-- 13: the rows read by a peer while an intermediate server inserts, reported back as an increment, become negative"
create_user 13 "SelectedRows = 100"
${CLICKHOUSE_CLIENT} -q "GRANT INSERT ON ${CLICKHOUSE_DATABASE}.insert_src TO ${U}_13"
query 13 "INSERT INTO FUNCTION cluster('test_shard_localhost', ${CLICKHOUSE_DATABASE}.insert_src)
    SETTINGS async_insert = 0, prefer_localhost_replica = 0 VALUES (1)"
# The increment of the intermediate server is an `Int64`, so it saturates at 2^63 - 1.
usage 13 "profile_events['SelectedRows'] >= 9223372036854775807, max_profile_events['SelectedRows']"
refused_query 13 "SELECT sum(number) FROM numbers(1)"
