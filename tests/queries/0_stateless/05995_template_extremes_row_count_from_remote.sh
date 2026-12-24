#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Extremes are two rows: the minimums and the maximums. The block of extremes that a server gets from
# another server, or a client from its server, is not produced locally, so the number of its rows has
# to be checked before the rows are used: the `Template` format prints `${min}` and `${max}` from the
# rows 0 and 1 of this block.
#
# The peer below speaks the native protocol and answers a `SELECT` with a block of extremes of as many
# rows as the name of the table says. It is queried in two ways:
# - through the `remote` table function, where the server formats the result (the HTTP interface);
# - directly by `clickhouse-client`, where the client formats the result.

# The names are unique per run, so that concurrent runs of this test do not interfere.
PEER_SCRIPT="${CLICKHOUSE_TMP}/05995_peer_${CLICKHOUSE_DATABASE}.py"
PEER_PORT_FILE="${CLICKHOUSE_TMP}/05995_peer_${CLICKHOUSE_DATABASE}.port"

rm -f "$PEER_PORT_FILE"

cat > "$PEER_SCRIPT" <<'EOF'
import functools
import os
import re
import shlex
import socket
import struct
import subprocess
import sys
import threading

port_file = sys.argv[1]
compressor = shlex.split(os.environ["CLICKHOUSE_COMPRESSOR"])

# The oldest revision that the settings of a query can be sent to. The older the revision,
# the fewer fields there are in the packets.
REVISION = 54429

# The packets of the client
CLIENT_HELLO, CLIENT_QUERY, CLIENT_DATA, CLIENT_CANCEL, CLIENT_PING, CLIENT_TABLES_STATUS_REQUEST, CLIENT_SCALAR = 0, 1, 2, 3, 4, 5, 7
# and of the server.
SERVER_HELLO, SERVER_DATA, SERVER_PONG, SERVER_END_OF_STREAM, SERVER_EXTREMES, SERVER_TABLES_STATUS_RESPONSE = 0, 1, 4, 5, 8, 9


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


def block(columns):
    """A block of `String` columns: `[(name, [values])]`."""
    # `BlockInfo`: `is_overflows` and `bucket_num` with the default values.
    out = b"\x01\x00\x02" + struct.pack("<i", -1) + b"\x00"
    out += varuint(len(columns)) + varuint(len(columns[0][1]))
    for name, values in columns:
        out += string(name) + string(b"String") + b"".join(string(value) for value in values)
    return out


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


def read_hello(reader):
    reader.string()  # The name of the client.
    reader.varuint()  # The major version,
    reader.varuint()  # the minor version
    reader.varuint()  # and the revision of the protocol.
    reader.string()  # The default database.
    reader.string()  # The user
    reader.string()  # and the password.


def read_query(reader):
    """Returns the text of the query and whether the blocks are compressed."""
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
    compressed = reader.varuint() != 0
    return reader.string().decode(), compressed


def skip_block(reader, compressed):
    """A block that the client sends along with the query: a scalar, or the empty block after them."""
    reader.string()  # The name of the scalar or of an external table.
    if compressed:
        # A block is small enough to be a single compressed frame.
        reader.exact(16)  # The checksum.
        header = reader.exact(9)  # The method, the compressed size (with this header) and the decompressed size.
        reader.exact(struct.unpack("<I", header[1:5])[0] - len(header))
    else:
        # `BlockInfo`.
        while True:
            field = reader.varuint()
            if field == 0:
                break
            reader.exact(1 if field == 1 else 4)
        if reader.varuint() != 0:
            raise ValueError("A block with columns is expected only compressed")
        reader.varuint()  # The number of rows.


@functools.lru_cache(maxsize=None)
def compress(content):
    """The frame of a compressed block has a checksum, so let `clickhouse-compressor` make it."""
    return subprocess.run(compressor + ["--none"], input=content, capture_output=True, check=True).stdout


def data_packet(packet_type, content, compressed):
    return varuint(packet_type) + string(b"") + (compress(content) if compressed else content)


def answer(query, compressed):
    if query.startswith("DESC"):
        description = block([(b"name", [b"x"]), (b"type", [b"String"]), (b"default_type", [b""]), (b"default_expression", [b""])])
        return data_packet(SERVER_DATA, description, compressed) + varuint(SERVER_END_OF_STREAM)

    extremes_rows = int(re.search(r"extremes_of_(\d+)_rows", query).group(1))
    return (
        data_packet(SERVER_DATA, block([(b"x", [b"b", b"a", b"c"])]), compressed)
        + data_packet(SERVER_EXTREMES, block([(b"x", [b"a", b"c", b"d"][:extremes_rows])]), compressed)
        + varuint(SERVER_END_OF_STREAM)
    )


def serve(connection):
    reader = Reader(connection)
    compressed = False
    try:
        with connection:
            while True:
                packet_type = reader.varuint()
                if packet_type == CLIENT_HELLO:
                    read_hello(reader)
                    connection.sendall(
                        varuint(SERVER_HELLO) + string(b"Peer") + varuint(20) + varuint(1) + varuint(REVISION)
                        + string(b"UTC") + string(b"peer") + varuint(0))
                elif packet_type == CLIENT_QUERY:
                    query, compressed = read_query(reader)
                    connection.sendall(answer(query, compressed))
                elif packet_type in (CLIENT_DATA, CLIENT_SCALAR):
                    skip_block(reader, compressed)
                elif packet_type == CLIENT_CANCEL:
                    pass
                elif packet_type == CLIENT_PING:
                    connection.sendall(varuint(SERVER_PONG))
                elif packet_type == CLIENT_TABLES_STATUS_REQUEST:
                    # Every table exists and is not replicated.
                    response = varuint(SERVER_TABLES_STATUS_RESPONSE)
                    count = reader.varuint()
                    response += varuint(count)
                    for _ in range(count):
                        response += string(reader.string()) + string(reader.string()) + b"\x00"
                    connection.sendall(response)
                else:
                    raise ValueError(f"Unexpected packet {packet_type}")
    except (EOFError, OSError):
        pass


listener = socket.create_server(("127.0.0.1", 0))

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

# Prints the result, or the name of the error, or the beginning of the output if it is neither of them.
function result_or_error()
{
    local output
    output=$(cat)
    grep -o -m1 -E '^[a-z,]+; min=[a-z]; max=[a-z]$|UNEXPECTED_PACKET_FROM_SERVER|INVALID_TEMPLATE_FORMAT|LOGICAL_ERROR' <<< "$output" \
        || echo "unexpected output: ${output:0:500}"
}

# The server passes the extremes of a remote server on only when that server runs the whole query, and the peer
# can do nothing else: it takes a query as text and answers with the final result. Two settings that some of
# the checks turn on change what the server asks for, so they are pinned:
# - with parallel replicas, the server asks for an intermediate stage of the query and finishes it by itself;
# - with `serialize_query_plan`, the server builds the plan for the remote server by itself, from a table
#   of its own with this name, and the table exists only on the peer.
function query_server()
{
    local rows=$1
    local format=$2
    ${CLICKHOUSE_CURL} -sS "${CLICKHOUSE_URL}" -d "
        SELECT x FROM remote('127.0.0.1:${PEER_PORT}', 'peer', 'extremes_of_${rows}_rows')
        FORMAT ${format}
        SETTINGS extremes = 1, enable_parallel_replicas = 0, serialize_query_plan = 0,
            format_template_row_format = '\${x:Raw}', format_template_rows_between_delimiter = ',',
            format_template_resultset_format = '\${data}; min=\${min}; max=\${max}'" 2>&1
}

function query_client()
{
    local rows=$1
    # shellcheck disable=SC2016,SC2086
    ${CLICKHOUSE_CLIENT_BINARY} --host 127.0.0.1 --port "${PEER_PORT}" --extremes 1 --format Template \
        --format_template_row_format '${x:Raw}' --format_template_rows_between_delimiter ',' \
        --format_template_resultset_format '${data}; min=${min}; max=${max}' \
        --query "SELECT x FROM extremes_of_${rows}_rows" 2>&1
}

echo 'The server formats the result of the peer:'
for rows in 2 0 1 3; do
    echo -n "Template, rows in extremes: ${rows}, result: "
    query_server "$rows" Template | result_or_error
done

# The other formats do not get such a block either.
echo -n "JSONCompact, rows in extremes: 1, result: "
query_server 1 JSONCompact | result_or_error

echo 'The client formats the result of the peer:'
for rows in 2 0 1 3; do
    echo -n "Template, rows in extremes: ${rows}, result: "
    query_client "$rows" | result_or_error
done
