#!/usr/bin/env bash

# The warnings of the server are a part of what is checked.
CLICKHOUSE_CLIENT_SERVER_LOGS_LEVEL=warning

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# The blocks of the `ProfileEvents` and `Log` packets are laid out by the server that sends them, while
# the receiving server appends their columns by position to the columns of its own packets, without a
# check of their types, and forwards the result to the client. So a block of any other structure than
# the expected one must not get that far: such `ProfileEvents` are refused, and such `Log` is dropped.
#
# The remote server here is a script that speaks just enough of the native protocol: it answers the
# handshake and then, whatever it is asked for, sends one packet and the end of the stream. The name
# of the user selects the packet.

PEER_SCRIPT="${CLICKHOUSE_TMP}/05995_peer_${CLICKHOUSE_DATABASE}.py"
PEER_PORT_FILE="${CLICKHOUSE_TMP}/05995_peer_${CLICKHOUSE_DATABASE}.port"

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
END_OF_STREAM = 5
LOG = 10
PROFILE_EVENTS = 14

# `ProfileEvents` of the present form are sent since this revision of the protocol.
REVISION = 54451
# Since this revision the sender tells the kind of serialization of every column.
REVISION_WITH_CUSTOM_SERIALIZATION = 54454

DEFAULT = 0
SPARSE = 1


def varuint(value):
    result = bytearray()
    while value >= 0x80:
        result.append((value & 0x7F) | 0x80)
        value >>= 7
    result.append(value)
    return bytes(result)


def string(value):
    return varuint(len(value)) + value


def column(name, type_name, data, kind=DEFAULT):
    return (name, type_name, data, kind)


# One default value in the sparse serialization: no values, only the number of the defaults
# at the end of a granule.
END_OF_GRANULE_FLAG = 1 << 62
SPARSE_THREAD_ID = column(b"thread_id", b"UInt64", varuint(END_OF_GRANULE_FLAG | 1), SPARSE)
THREAD_ID = column(b"thread_id", b"UInt64", struct.pack("<Q", 0))
EXTRA = column(b"extra", b"UInt64", struct.pack("<Q", 0))

# The columns of the expected block of `ProfileEvents`, with one row.
HOST_NAME = column(b"host_name", b"String", string(b"fake_peer"))
CURRENT_TIME = column(b"current_time", b"DateTime", struct.pack("<I", 0))
TYPE = column(b"type", b"Enum8('increment' = 1, 'gauge' = 2)", struct.pack("<b", 1))
NAME = column(b"name", b"String", string(b"ProfileEventOfFakePeer"))
VALUE = column(b"value", b"Int64", struct.pack("<q", 123456789))

# The columns of the expected block of `Log`, with one row.
EVENT_TIME = column(b"event_time", b"DateTime", struct.pack("<I", 0))
EVENT_TIME_MICROSECONDS = column(b"event_time_microseconds", b"UInt32", struct.pack("<I", 0))
QUERY_ID = column(b"query_id", b"String", string(b"query_of_fake_peer"))
PRIORITY = column(b"priority", b"Int8", struct.pack("<b", 4))
SOURCE = column(b"source", b"String", string(b"FakePeer"))
TEXT = column(b"text", b"String", string(b"LogMessageOfFakePeer"))

# The user name -> the revision of the protocol, the packet and the columns of its block.
SCENARIOS = {
    "expected": (REVISION, PROFILE_EVENTS, [HOST_NAME, CURRENT_TIME, THREAD_ID, TYPE, NAME, VALUE]),
    "extra_column": (REVISION, PROFILE_EVENTS, [HOST_NAME, CURRENT_TIME, THREAD_ID, TYPE, NAME, VALUE, EXTRA]),
    "missing_column": (REVISION, PROFILE_EVENTS, [HOST_NAME, CURRENT_TIME, THREAD_ID, TYPE, NAME]),
    "no_columns": (REVISION, PROFILE_EVENTS, []),
    "another_order": (REVISION, PROFILE_EVENTS, [HOST_NAME, CURRENT_TIME, THREAD_ID, TYPE, VALUE, NAME]),
    "another_name": (
        REVISION,
        PROFILE_EVENTS,
        [HOST_NAME, CURRENT_TIME, THREAD_ID, TYPE, NAME, column(b"amount", b"Int64", struct.pack("<q", 123456789))],
    ),
    "another_type": (
        REVISION,
        PROFILE_EVENTS,
        [HOST_NAME, CURRENT_TIME, THREAD_ID, TYPE, NAME, column(b"value", b"String", string(b"123456789"))],
    ),
    "sparse_column": (
        REVISION_WITH_CUSTOM_SERIALIZATION,
        PROFILE_EVENTS,
        [HOST_NAME, CURRENT_TIME, SPARSE_THREAD_ID, TYPE, NAME, VALUE],
    ),
    # The servers of the previous revision send the total values of the counters as `UInt64`.
    # Nothing can use them, so they are skipped instead of being refused.
    "previous_revision": (
        REVISION - 1,
        PROFILE_EVENTS,
        [HOST_NAME, CURRENT_TIME, THREAD_ID, TYPE, NAME, column(b"value", b"UInt64", struct.pack("<Q", 123456789))],
    ),
    "log_expected": (
        REVISION,
        LOG,
        [EVENT_TIME, EVENT_TIME_MICROSECONDS, HOST_NAME, QUERY_ID, THREAD_ID, PRIORITY, SOURCE, TEXT],
    ),
    "log_extra_column": (
        REVISION,
        LOG,
        [EVENT_TIME, EVENT_TIME_MICROSECONDS, HOST_NAME, QUERY_ID, THREAD_ID, PRIORITY, SOURCE, TEXT, EXTRA],
    ),
    "log_sparse_column": (
        REVISION_WITH_CUSTOM_SERIALIZATION,
        LOG,
        [EVENT_TIME, EVENT_TIME_MICROSECONDS, HOST_NAME, QUERY_ID, SPARSE_THREAD_ID, PRIORITY, SOURCE, TEXT],
    ),
}


def hello(revision):
    packet = varuint(HELLO)
    packet += string(b"FakePeer")
    packet += varuint(21) + varuint(12) + varuint(revision)
    packet += string(b"UTC")
    packet += string(b"fake_peer")
    packet += varuint(0)
    return packet


def packet_with_block(packet_type, revision, columns):
    packet = varuint(packet_type)
    # The name of an external table, it is always empty.
    packet += string(b"")
    # The block info: is_overflows = 0, bucket_num = -1.
    packet += varuint(1) + b"\x00" + varuint(2) + struct.pack("<i", -1) + varuint(0)
    packet += varuint(len(columns))
    packet += varuint(1 if columns else 0)
    for name, type_name, data, kind in columns:
        packet += string(name) + string(type_name)
        if revision >= REVISION_WITH_CUSTOM_SERIALIZATION:
            packet += b"\x00" if kind == DEFAULT else b"\x01" + bytes([kind])
        packet += data
    return packet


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
        revision, packet_type, columns = SCENARIOS[read_string(reader).decode()]
        read_string(reader)

        connection.sendall(hello(revision))

        # The answer does not depend on the query, so it is sent as soon as the query begins to arrive.
        read_exactly(reader, 1)
        connection.sendall(packet_with_block(packet_type, revision, columns) + varuint(END_OF_STREAM))

        # The other side closes the connection, so that it reads the whole answer before that.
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
# shellcheck disable=SC2064
trap "kill $PEER_PID 2>/dev/null; rm -f '$PEER_SCRIPT' '$PEER_PORT_FILE'" EXIT

for _ in {1..300}; do
    [ -s "$PEER_PORT_FILE" ] && break
    sleep 0.1
done

PEER_PORT=$(cat "$PEER_PORT_FILE")

SCENARIOS="expected extra_column missing_column no_columns another_order another_name another_type sparse_column previous_revision"
SCENARIOS+=" log_expected log_extra_column log_sparse_column"

# The structure of the tables is specified, so that the server does not ask the peer for it, and
# the remote table is a table function, so that the server does not ask for its status either.
# This version does not parse `view(SELECT ...)` here, and does not take `view((SELECT ...))` as a query
# when it analyzes the query for the remote server with `serialize_query_plan`, so it is `values`.
for scenario in $SCENARIOS; do
    echo "CREATE TABLE peer_${scenario} (x UInt8)
        AS remote('127.0.0.1:${PEER_PORT}', values('x UInt8', 1), '${scenario}');"
done | $CLICKHOUSE_CLIENT

for scenario in $SCENARIOS; do
    # The peer sends no data, so the result is empty. The client prints the profile events and the logs
    # that it receives, which are the ones of the server and, if the server has accepted them, of the peer.
    output=$($CLICKHOUSE_CLIENT --print-profile-events --query "SELECT * FROM peer_${scenario}" 2>&1)
    exit_code=$?

    outcome=$(echo "$output" | grep -o -E \
        -e "ProfileEventOfFakePeer: [0-9]+ \((increment|gauge)\)" \
        -e "Unexpected structure of a block with profile events" \
        -e "<[A-Za-z]+> FakePeer: LogMessageOfFakePeer" \
        -e "Log block have different structure" \
        | sort -u)

    echo "${scenario}: exit code ${exit_code}, ${outcome:-nothing of the peer}"
done

$CLICKHOUSE_CLIENT --query "SELECT 'The server is alive'"
