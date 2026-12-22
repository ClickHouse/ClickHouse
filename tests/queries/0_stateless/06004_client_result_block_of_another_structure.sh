#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `clickhouse-client` formats every block of the result with the types of the first one, so it must refuse
# a block of data, totals or extremes of another structure, and totals or extremes of another number of rows.
# The server is a script that speaks the native protocol and answers as the name of the table says.
# The interactive `help` command, which concatenates the blocks of its queries, is checked too.

PEER_SCRIPT="${CLICKHOUSE_TMP}/06004_peer_${CLICKHOUSE_DATABASE}.py"
PEER_PORT_FILE="${CLICKHOUSE_TMP}/06004_peer_${CLICKHOUSE_DATABASE}.port"
HELP_EXPECT="${CLICKHOUSE_TMP}/06004_help_${CLICKHOUSE_DATABASE}.exp"
HISTORY_FILE="${CLICKHOUSE_TMP}/06004_history_${CLICKHOUSE_DATABASE}"

rm -f "$PEER_PORT_FILE"

cat > "$PEER_SCRIPT" <<'EOF'
import itertools
import os
import re
import socket
import struct
import sys
import threading

REVISION = 54429

SERVER_HELLO, SERVER_DATA, SERVER_PONG, SERVER_END_OF_STREAM, SERVER_TOTALS, SERVER_EXTREMES = 0, 1, 4, 5, 7, 8


def varuint(value):
    out = bytearray()
    while True:
        byte = value & 0x7F
        value >>= 7
        out.append(byte | 0x80 if value else byte)
        if not value:
            return bytes(out)


def string(value):
    return varuint(len(value)) + value


def strings(*values):
    return (b"String", len(values), b"".join(string(value) for value in values))


def uint64s(*values):
    return (b"UInt64", len(values), b"".join(struct.pack("<Q", value) for value in values))


def block(**columns):
    """A block of `name=(type, rows, data)` columns."""
    rows = {column[1] for column in columns.values()}
    assert len(rows) == 1
    # `BlockInfo`: `is_overflows` and `bucket_num` with the default values.
    out = b"\x01\x00\x02" + struct.pack("<i", -1) + b"\x00" + varuint(len(columns)) + varuint(rows.pop())
    for name, (type_name, _, data) in columns.items():
        out += string(name.encode()) + string(type_name) + data
    return out


def packet(packet_type, content):
    return varuint(packet_type) + string(b"") + content


ANSWERS = {
    "extremes_string": [(SERVER_DATA, block(x=strings(b"b", b"a", b"c"))), (SERVER_EXTREMES, block(x=strings(b"a", b"c")))],
    "extremes_uint64": [(SERVER_DATA, block(x=strings(b"b", b"a", b"c"))), (SERVER_EXTREMES, block(x=uint64s(1, 2)))],
    "data_uint64": [(SERVER_DATA, block(x=strings(b"b", b"a", b"c"))), (SERVER_DATA, block(x=uint64s(1, 2)))],
    "header_uint64": [(SERVER_DATA, block(x=strings())), (SERVER_DATA, block(x=uint64s(1, 2)))],
    "totals_string": [(SERVER_DATA, block(x=strings(b"b", b"a", b"c"))), (SERVER_TOTALS, block(x=strings(b"z")))],
    "totals_uint64": [(SERVER_DATA, block(x=strings(b"b", b"a", b"c"))), (SERVER_TOTALS, block(x=uint64s(1)))],
    "totals_two_rows": [(SERVER_DATA, block(x=strings(b"b", b"a", b"c"))), (SERVER_TOTALS, block(x=strings(b"y", b"z")))],
    "totals_zero_rows": [(SERVER_DATA, block(x=strings(b"b", b"a", b"c"))), (SERVER_TOTALS, block(x=strings()))],
    "data_fewer_columns": [(SERVER_DATA, block(x=strings(b"b"), y=strings(b"c"))), (SERVER_DATA, block(x=strings(b"d")))],
    "data_more_columns": [(SERVER_DATA, block(x=strings(b"b"))), (SERVER_DATA, block(x=strings(b"c"), y=strings(b"d")))],
    "data_other_name": [(SERVER_DATA, block(x=strings(b"b", b"a", b"c"))), (SERVER_DATA, block(y=strings(b"d")))],
}


class Reader:
    def __init__(self, connection):
        self.connection = connection

    def exact(self, size):
        data = b""
        while len(data) < size:
            piece = self.connection.recv(size - len(data))
            if not piece:
                raise EOFError
            data += piece
        return data

    def varuint(self):
        value = 0
        for shift in range(0, 64, 7):
            byte = self.exact(1)[0]
            value |= (byte & 0x7F) << shift
            if not byte & 0x80:
                break
        return value

    def string(self):
        return self.exact(self.varuint())


def read_query(reader):
    reader.string()  # The identifier of the query.

    # `ClientInfo`.
    if reader.exact(1)[0] != 0:  # The kind of the query.
        reader.string()  # The initial user,
        reader.string()  # the initial identifier of the query
        reader.string()  # and the initial address.
        interface = reader.exact(1)[0]
        if interface == 1:  # TCP.
            reader.string()  # The user of the operating system.
            reader.string()  # The name of the host.
            reader.string()  # The name of the client.
            reader.varuint()  # The major version,
            reader.varuint()  # the minor version
            reader.varuint()  # and the revision of the protocol.
        elif interface == 2:  # HTTP.
            reader.exact(1)  # The method.
            reader.string()  # The user agent.
        reader.string()  # The quota key.
        if interface == 1:
            reader.varuint()  # The patch version.

    # The settings: the name, the flags and the value of each one. An empty name ends the list.
    while reader.string():
        reader.varuint()
        reader.string()

    reader.varuint()  # The stage.
    reader.varuint()  # The compression, which the client is asked to turn off.
    return reader.string().decode()


def skip_block(reader):
    """The empty block that the client sends after the query."""
    reader.string()
    while True:
        field = reader.varuint()
        if field == 0:
            break
        reader.exact(1 if field == 1 else 4)
    reader.varuint()
    reader.varuint()


# The `help` command: the first run gets a block of another type right after the header,
# the next ones after a block of the result.
DOCUMENTATION = [
    [
        (SERVER_DATA, block(name=strings(), type=strings(), description=strings())),
        (SERVER_DATA, block(name=uint64s(1), type=strings(b"Function"), description=strings(b"d"))),
    ],
    [
        (SERVER_DATA, block(name=strings(), type=strings(), description=strings())),
        (SERVER_DATA, block(name=strings(b"zzz"), type=strings(b"Function"), description=strings(b"d"))),
        (SERVER_DATA, block(name=uint64s(1), type=strings(b"Function"), description=strings(b"d"))),
    ],
]
documentation_queries = itertools.count()

# The questions about `readonly` and `dialect` of the session, which may precede the queries of the `help` command.
# The client sends no query parameters at this revision, so both get the same answer.
SETTINGS = [(SERVER_DATA, block(value=strings())), (SERVER_DATA, block(value=strings(b"0")))]


def answer(query):
    if "system.documentation" in query:
        packets = DOCUMENTATION[min(next(documentation_queries), 1)]
    elif "system.settings" in query:
        packets = SETTINGS
    else:
        table = re.search(r"FROM (\w+)", query)
        packets = ANSWERS.get(table.group(1), []) if table else []
    return b"".join(packet(packet_type, content) for packet_type, content in packets) + varuint(SERVER_END_OF_STREAM)


def serve(connection):
    reader = Reader(connection)
    try:
        with connection:
            while True:
                packet_type = reader.varuint()
                if packet_type == 0:  # Hello: the name of the client, its version, the database, the user, the password.
                    reader.string()
                    reader.varuint()
                    reader.varuint()
                    reader.varuint()
                    reader.string()
                    reader.string()
                    reader.string()
                    connection.sendall(
                        varuint(SERVER_HELLO) + string(b"Peer") + varuint(20) + varuint(1) + varuint(REVISION)
                        + string(b"UTC") + string(b"peer") + varuint(0))
                elif packet_type == 1:  # Query.
                    connection.sendall(answer(read_query(reader)))
                elif packet_type == 2:  # Data.
                    skip_block(reader)
                elif packet_type == 4:  # Ping.
                    connection.sendall(varuint(SERVER_PONG))
                elif packet_type != 3:  # Cancel.
                    raise ValueError(f"Unexpected packet {packet_type}")
    except (EOFError, OSError):
        pass


listener = socket.create_server(("127.0.0.1", 0))

with open(sys.argv[1] + ".tmp", "w") as f:
    f.write(str(listener.getsockname()[1]))
os.rename(sys.argv[1] + ".tmp", sys.argv[1])

while True:
    connection, _ = listener.accept()
    threading.Thread(target=serve, args=(connection,), daemon=True).start()
EOF

python3 "$PEER_SCRIPT" "$PEER_PORT_FILE" &
PEER_PID=$!
# shellcheck disable=SC2064
trap "kill $PEER_PID 2>/dev/null; rm -f '$PEER_SCRIPT' '$PEER_PORT_FILE' '$HELP_EXPECT' '$HISTORY_FILE'" EXIT

for _ in {1..300}; do
    [ -s "$PEER_PORT_FILE" ] && break
    sleep 0.1
done

PEER_PORT=$(cat "$PEER_PORT_FILE")

# Prints `crash`, or the name of the error, or the output with the line breaks replaced by spaces.
function query_client()
{
    local table=$1
    local format=$2
    local output code output_line
    # shellcheck disable=SC2016,SC2086
    output=$(${CLICKHOUSE_CLIENT_BINARY} --host 127.0.0.1 --port "${PEER_PORT}" --compression 0 --extremes 1 --format "$format" \
        --format_template_row_format '${x:Raw}' --format_template_rows_between_delimiter ',' \
        --format_template_resultset_format '${data}; min=${min}; max=${max}' \
        --query "SELECT x FROM ${table}" 2>&1)
    code=$?
    output_line=${output//$'\n'/ }
    echo -n "${table}, ${format}: "
    if [ "$code" -ge 128 ] || grep -q 'Received signal' <<< "$output"; then
        echo "crash"
    else
        grep -o -m1 -E 'UNEXPECTED_PACKET_FROM_SERVER|INVALID_TEMPLATE_FORMAT|LOGICAL_ERROR' <<< "$output" \
            || echo "${output_line:0:200}"
    fi
}

query_client extremes_string Template
query_client extremes_uint64 Template
query_client extremes_uint64 JSONCompact
query_client data_uint64 TabSeparated
query_client header_uint64 TabSeparated
query_client totals_string TabSeparated
query_client totals_uint64 TabSeparated
query_client totals_two_rows TabSeparated
query_client totals_zero_rows TabSeparated
query_client data_fewer_columns TabSeparated
query_client data_more_columns TabSeparated
query_client data_other_name TabSeparated

cat > "$HELP_EXPECT" <<'EOF'
log_user 0
set timeout 60
set label [lindex $argv 1]

spawn bash -c [lindex $argv 0]
expect {
    ":) " {}
    timeout { puts "${label}: no prompt"; exit 0 }
    eof { puts "${label}: no prompt"; exit 0 }
}
send -- "help zzz\r"
set wait_for_prompt 0
expect {
    "Unexpected structure of a block of data from the server" { puts "${label}: UNEXPECTED_PACKET_FROM_SERVER"; set wait_for_prompt 1 }
    "Received signal" { puts "${label}: crash" }
    -re {The help command failed:[^\n]*\n} { puts "${label}: another error"; set wait_for_prompt 1 }
    ":) " { puts "${label}: no error" }
    eof { puts "${label}: crash" }
    timeout { puts "${label}: timeout" }
}
# After an error the client is still printing it. Ctrl-D sent before the client is back at the prompt is lost,
# and the client then waits for input until the timeout: wait for the prompt first.
if { $wait_for_prompt } {
    expect {
        ":) " {}
        eof { puts "${label}: no prompt after the error"; exit 0 }
        timeout { puts "${label}: no prompt after the error"; exit 0 }
    }
}
send -- "\4"
expect eof
EOF

HELP_CLIENT="${CLICKHOUSE_CLIENT_BINARY} --host 127.0.0.1 --port ${PEER_PORT} --compression 0 --disable_suggestion --no-warnings --progress no --highlight 0 --history_file=${HISTORY_FILE}"
expect -f "$HELP_EXPECT" "$HELP_CLIENT" help_header_uint64
expect -f "$HELP_EXPECT" "$HELP_CLIENT" help
