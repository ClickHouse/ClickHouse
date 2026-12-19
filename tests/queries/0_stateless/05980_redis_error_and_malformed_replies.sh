#!/usr/bin/env bash
# Tags: no-random-detach
# Tag no-random-detach: the test counts the connections that the `Redis` table opens to a mock server, and a
#   reattached table connects again

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A fake Redis server replies to `MGET` of one key with a reply that depends on the name of the key:
# an error, a reply of another type, malformed replies, a reply cut in the middle, and valid ones.
# The key `connections` returns the number of connections that the server has accepted so far.
#
# The table has a pool of one connection, so the number shows whether the connection was used again:
# - an error reply and a complete reply of an unexpected type are exceptions, and the connection is kept;
# - after a malformed reply or a lost connection it must not be used again: the next query connects again;
# - a connection that the server has closed while it was idle is replaced without an error.

PORT_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_port"
CLOSED_FILE="${CLICKHOUSE_TMP}/${CLICKHOUSE_TEST_UNIQUE_NAME}_closed"
rm -f "$PORT_FILE" "$CLOSED_FILE"

python3 - "$PORT_FILE" "$CLOSED_FILE" <<'EOF' &
import os, socket, sys, threading

port_file, closed_file = sys.argv[1], sys.argv[2]

server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind(('127.0.0.1', 0))
server.listen()
server.settimeout(300)
with open(port_file + '.tmp', 'w') as f:
    f.write(str(server.getsockname()[1]))
os.rename(port_file + '.tmp', port_file)

num_connections = 0

def string(value):
    # A short `String` as ClickHouse serializes it in binary: the length in one byte, then the bytes.
    return bytes([len(value)]) + value

def bulk(value):
    return b'$%d\r\n%s\r\n' % (len(value), value)

NO_VALUE = b'*1\r\n$-1\r\n'

REPLIES = {
    # Complete replies.
    b'error': b'-ERR something is wrong\r\n',
    b'integer': b':5\r\n',
    b'nil_array': b'*-1\r\n',
    b'missing': NO_VALUE,
    b'binary': b'*1\r\n' + bulk(string(b'x\r\n\x00$-1\r\n*y')),
    # Malformed replies.
    b'negative_size': b'*1\r\n$-5\r\n',
    b'huge_size': b'*1\r\n$999999999999\r\n',
    b'negative_array_size': b'*-7\r\n',
    b'unknown_type': b'*1\r\n?\r\n',
    b'no_line_end': b'*1\r\n$3\r\nabcde',
    b'not_a_number': b'*1\r\n$3x\r\n',
}

def serve(conn):
    with conn, conn.makefile('rb') as reader:
        try:
            while True:
                header = reader.readline()
                if not header:
                    return
                args = []
                for _ in range(int(header[1:])):
                    length = int(reader.readline()[1:])
                    args.append(reader.read(length + 2)[:-2])
                if len(args) != 2 or args[0] != b'MGET':
                    conn.sendall(b'-ERR unexpected command\r\n')
                    continue
                # The key is a `String` serialized in binary.
                key = args[1][1:]
                if key == b'connections':
                    conn.sendall(b'*1\r\n' + bulk(string(str(num_connections).encode())))
                elif key == b'truncated':
                    conn.sendall(b'*1\r\n$10\r\nabc')
                    return
                elif key == b'close':
                    conn.sendall(NO_VALUE)
                    # Sends FIN now. `close` does it only after the file object of the socket is closed too.
                    conn.shutdown(socket.SHUT_RDWR)
                    with open(closed_file, 'w'):
                        pass
                    return
                else:
                    conn.sendall(REPLIES[key])
        except (OSError, ValueError, KeyError):
            pass

try:
    while True:
        conn, _ = server.accept()
        num_connections += 1
        threading.Thread(target=serve, args=(conn,), daemon=True).start()
except socket.timeout:
    pass
EOF
SERVER_PID=$!

for _ in {1..100}; do
    [ -f "$PORT_FILE" ] && break
    sleep 0.1
done
PORT=$(cat "$PORT_FILE")

$CLICKHOUSE_CLIENT --query "CREATE TABLE redis_replies (k String, v String) ENGINE = Redis('127.0.0.1:${PORT}', 0, '', 1) PRIMARY KEY k"

function connections()
{
    echo "connections: $($CLICKHOUSE_CLIENT --query "SELECT v FROM redis_replies WHERE k = 'connections'" 2>&1)"
}

# The name of the key, and then the parts of the message of the expected exception.
function check_exception()
{
    local key=$1
    shift
    local output
    output=$($CLICKHOUSE_CLIENT --query "SELECT v FROM redis_replies WHERE k = '${key}'" 2>&1)
    for expected in "$@"; do
        if ! grep -q -F "$expected" <<< "$output"; then
            echo "${key}: expected '${expected}' in: ${output}"
            return
        fi
    done
    echo "${key}: OK"
}

connections

check_exception error 'replied to the command MGET with an error: ERR something is wrong' 'INTERNAL_REDIS_ERROR'
connections
check_exception integer 'Unexpected type of a reply from Redis: integer, expected: array' 'UNEXPECTED_PACKET_FROM_SERVER'
connections
check_exception nil_array 'returned 0 values for MGET of 1 keys' 'INTERNAL_REDIS_ERROR'
connections
$CLICKHOUSE_CLIENT --query "SELECT count() FROM redis_replies WHERE k = 'missing'"
$CLICKHOUSE_CLIENT --query "SELECT v FROM redis_replies WHERE k = 'binary'"
connections

check_exception negative_size 'Invalid size -5 of a bulk string' 'UNEXPECTED_PACKET_FROM_SERVER'
connections
check_exception huge_size 'Invalid size 999999999999 of a bulk string' 'UNEXPECTED_PACKET_FROM_SERVER'
connections
check_exception negative_array_size 'Invalid size -7 of an array' 'UNEXPECTED_PACKET_FROM_SERVER'
connections
check_exception unknown_type 'Unexpected type 0x3f of a reply' 'UNEXPECTED_PACKET_FROM_SERVER'
connections
check_exception no_line_end 'Expected a line end' 'UNEXPECTED_PACKET_FROM_SERVER'
connections
check_exception not_a_number "Invalid integer '3x'" 'UNEXPECTED_PACKET_FROM_SERVER'
connections
check_exception truncated 'Lost connection to Redis server'
connections

$CLICKHOUSE_CLIENT --query "SELECT count() FROM redis_replies WHERE k = 'close'"
for _ in {1..100}; do
    [ -f "$CLOSED_FILE" ] && break
    sleep 0.1
done
connections

$CLICKHOUSE_CLIENT --query "DROP TABLE redis_replies"

kill $SERVER_PID 2>/dev/null
wait $SERVER_PID 2>/dev/null
rm -f "$PORT_FILE" "$CLOSED_FILE"
