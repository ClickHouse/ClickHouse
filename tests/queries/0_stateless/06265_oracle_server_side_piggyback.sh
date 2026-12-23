#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# An Oracle server may put messages of the type `SERVER_SIDE_PIGGYBACK` into any response. The client has to
# consume the body of every opcode it knows (`ServerPiggyback` in src/Core/Oracle/Protocol.h) and to refuse an
# opcode it does not know, instead of reading the rest of the response at a wrong offset. The table function
# is described in docs/reference/functions/table-functions/oracle.mdx.

server="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.py"
port_fifo="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}.port"

cat > "$server" <<'PY'
#!/usr/bin/env python3

# A server that speaks the Oracle Net protocol up to the negotiation of the data types. That negotiation it
# answers with the piggyback messages that the name of the service asks for, and with an error after them.

import socket
import struct

# The bytes below that are not the piggyback messages are the ones that Oracle Database 23ai sends.

# The accept packet. It tells the version 319 of the protocol, after which the length of a packet takes four bytes.
ACCEPT = bytes.fromhex(
    "003d000002000000013f00010000000001000000003dc50000000000000000000000ffff0000ffff001a000000a2b5d1df44"
    "852f19532b5c0e2866941d")

# The reply to the negotiation of the protocol: the banner, the character sets and the capabilities of the server.
PROTOCOL = bytes.fromhex(
    "0106004c696e7578333930782f4c696e75782d322e342e78006903010a006603400301400366030166034803014803660301"
    "660352030152036603016603610301610366030166031f03081f0366030100640000006001240f050b0c030c0c0504050d06"
    "09070805050505050f05050505050a050505050504050607080823472347081123081141b0470083036907d0030000000000"
    "00000000000000000000000000000000000000000000000000000000000000003706010101ef2f011c010101010101017fff"
    "031003030101ff01ffff010f0101ff01060df6097f050fff0d0b02ff030000000000070202040d0201000118007f01020000"
    "0000")

# The result of a call that has failed with the error 1033, the one of a database that is still starting up.
# Its number stands at a fixed place in the message, so the client reads it only when every message before it
# has been consumed byte for byte.
SERVER_ERROR = bytes.fromhex("0401010110000000000000000000000000000000000000010000000000000002040900000000")

# One message of the type `SERVER_SIDE_PIGGYBACK` (23 = 0x17) for every opcode that the client knows. The body
# of each is the shortest one of its shape: a universal integer of the value zero is the single byte 00.
DEFINED_OPCODES = bytes.fromhex(
    "1707 00"                               # LTXID: an empty logical transaction identifier
    "1701"                                  # QUERY_CACHE_INVALIDATION: no body
    "1703"                                  # TRACE_EVENT: no body
    "1702 00 00"                            # OS_PID_MTS: no process identifier, an empty name
    "1705 00 00 00 00 00"                   # SYNC: no data types, no keyword pairs, no flags
    "1709 00 00"                            # EXT_SYNC
    "1708 00 00 00 00 00 00"                # AC_REPLAY_CONTEXT
    "1704 00 00 0101 00 00 00 00 00 00 00"  # SESS_RET: one keyword pair, the session number zero
    "170a 00 00 00 00 00")                  # SESS_SIGNATURE

# The opcode 99, which is not one of the opcodes above.
UNKNOWN_OPCODE = bytes.fromhex("1763")

def receive_packet(stream, length_size):
    """A packet has a header of eight bytes that starts with the length of the packet."""
    header = stream.read(8)
    return stream.read(int.from_bytes(header[:length_size], "big") - 8)

def send_messages(connection, messages):
    """A data packet: the header with the length and the type 6, the flags of the data, and the messages."""
    connection.sendall(struct.pack(">IBBH", 8 + 2 + len(messages), 6, 0, 0) + b"\x00\x00" + messages)

def serve(connection):
    try:
        connection.settimeout(60)
        stream = connection.makefile("rb")
        # The connect packet, and the connect data in the next packet if it is long.
        connect_data = receive_packet(stream, 2)
        if b"SERVICE_NAME=" not in connect_data:
            connect_data = receive_packet(stream, 2)
        connection.sendall(ACCEPT)
        receive_packet(stream, 4)
        send_messages(connection, PROTOCOL)
        receive_packet(stream, 4)
        unknown = b"SERVICE_NAME=unknown_opcode)" in connect_data
        send_messages(connection, (UNKNOWN_OPCODE if unknown else DEFINED_OPCODES) + SERVER_ERROR)
    except OSError:
        pass  # The client has closed the connection.
    finally:
        connection.close()

listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
listener.bind(("127.0.0.1", 0))
listener.listen(16)
print(listener.getsockname()[1], flush=True)
listener.settimeout(120)
while True:
    try:
        serve(listener.accept()[0])
    except OSError:
        break
PY

rm -f "$port_fifo"
mkfifo "$port_fifo"
python3 "$server" > "$port_fifo" &
server_pid=$!
trap 'kill "$server_pid" 2>/dev/null; wait "$server_pid" 2>/dev/null; rm -f "$server" "$port_fifo"' EXIT
read -r port < "$port_fifo"

# A client that consumed every piggyback message and stayed in step with the response reads the number of the
# error of the server; one that met an unknown opcode stops at once instead of reading the rest at a wrong
# offset. The deadline is far because the test is not about it: the machine can be busy with other tests.
for service in defined_opcodes unknown_opcode
do
    echo "${service}:"
    $CLICKHOUSE_CLIENT --enable_oracle 1 --query \
        "SELECT count() FROM oracle('127.0.0.1:${port}', '${service}', 'piggyback', 'user', 'qwerty', SETTINGS connect_timeout = 60)" 2>&1 \
        | grep -o -m1 -e 'ORA-[0-9]\+' -e '(ORACLE_ERROR)' -e '(UNEXPECTED_PACKET_FROM_SERVER)'
done
