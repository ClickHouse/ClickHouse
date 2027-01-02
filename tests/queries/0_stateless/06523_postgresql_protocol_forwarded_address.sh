#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: starts a further server process, which the fast test image does not carry.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Behind a `proxy1` layer of the `protocols` section, the PostgreSQL protocol takes the address of the
# client from the PROXY protocol header, as the native protocol does: it is recorded as `forwarded_for`,
# and with `auth_use_forwarded_address` it is the address the user is authenticated with. The address of
# the proxy itself stays in `connection_address` and `connection_port` of `system.query_log`.

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_postgresql_forwarded_address"
rm -rf "$work" && mkdir -p "$work"
touch "$work/server.log"   # the waiting loop below reads the log from the first moment on

pid=""
cleanup() { [ -n "$pid" ] && kill "$pid" 2>/dev/null; wait 2>/dev/null; rm -rf "$work"; }
trap cleanup EXIT

# `<port>0</port>` leaves the port to the OS, so copies of this test do not collide on one; the
# `postgres` layer carries no port of its own and only serves as the layer below `proxy1`.
# `local_only` may connect from 127.0.0.1 only, `forwarded_only` from 1.2.3.4 only.
cat > "$work/config.xml" <<EOF
<clickhouse>
    <logger><level>information</level><log>$work/server.log</log><errorlog>$work/server.err.log</errorlog><console>0</console></logger>
    <listen_host>127.0.0.1</listen_host>
    <path>$work/data/</path><tmp_path>$work/data/tmp/</tmp_path><user_files_path>$work/data/user_files/</user_files_path>
    <auth_use_forwarded_address>1</auth_use_forwarded_address>
    <protocols>
        <postgres><type>postgres</type></postgres>
        <proxy_postgres><type>proxy1</type><impl>postgres</impl><host>127.0.0.1</host><port>0</port><description>PROXYv1 over PostgreSQL protocol</description></proxy_postgres>
    </protocols>
    <users>
        <local_only><no_password/><profile>default</profile><quota>default</quota><networks><ip>127.0.0.1</ip></networks></local_only>
        <forwarded_only><no_password/><profile>default</profile><quota>default</quota><networks><ip>1.2.3.4</ip></networks></forwarded_only>
    </users>
    <profiles><default><log_queries>1</log_queries></default></profiles><quotas><default/></quotas>
    <query_log><database>system</database><table>query_log</table></query_log>
</clickhouse>
EOF

$CLICKHOUSE_BINARY server --config-file="$work/config.xml" > "$work/stdout.log" 2>&1 &
pid=$!

python3 - "$work/server.log" <<'EOF'
import re, socket, struct, sys, time

LOG = sys.argv[1]               # the log of the server, which names the port of the listener
HEADER = b"PROXY TCP4 1.2.3.4 5.6.7.8 1111 2222\r\n"
QUERY = "SELECT currentUser(), forwarded_for, IPv6NumToString(address) FROM system.processes WHERE query_id = queryID()"
# The query above in `system.query_log`: its `address` and `port` are the forwarded ones, while `connection_address`
# and `connection_port` are those of the physical peer (the proxy), which is the client socket of this script.
QUERY_LOG = (
    "SELECT IPv6NumToString(address), port, IPv6NumToString(connection_address), connection_port = {port} "
    "FROM system.query_log WHERE query = '" + QUERY.replace("'", "''") + "' AND type = 'QueryFinish' "
    "AND current_database = currentDatabase() ORDER BY event_time_microseconds DESC LIMIT 1"
)
STEP = 1.0 / 50                 # between two reads of the log below, which waits for a condition
# The answers to the SCRAM-SHA-256 exchange that a denied user gets before the error, by the type of the request.
CLIENT_FIRST = b"n,,n=,r=nonce"
SCRAM_ANSWERS = {
    10: b"SCRAM-SHA-256\x00" + struct.pack(">i", len(CLIENT_FIRST)) + CLIENT_FIRST,
    11: b"c=biws,r=nonce,p=proof",
}


def listening_port():
    """The port the OS gave to the `proxy1` listener, from the line the server logs about it."""
    deadline = time.time() + 60
    while time.time() < deadline:
        log = open(LOG, "rb").read().decode("utf-8", "replace")
        found = re.search(r"PROXYv1 over PostgreSQL protocol: 127\.0\.0\.1:([0-9]+)", log)
        if found:
            return int(found.group(1))
        time.sleep(STEP)
    raise RuntimeError("the server did not start the proxy1 listener")


def read_message(sock):
    """Reads one backend message: a type byte, a length that counts itself, and the body."""
    def recv_exactly(size):
        data = b""
        while len(data) < size:
            chunk = sock.recv(size - len(data))
            if not chunk:
                raise AssertionError("the connection closed before a complete message")
            data += chunk
        return data

    message_type = recv_exactly(1)
    (length,) = struct.unpack(">i", recv_exactly(4))
    return message_type, recv_exactly(length - 4)


def read_until_ready(sock):
    """The messages up to `ReadyForQuery`, or up to an `ErrorResponse`."""
    messages = []
    while True:
        message = read_message(sock)
        messages.append(message)
        if message[0] in (b"Z", b"E"):
            return messages
        if message[0] == b"R":
            answer = SCRAM_ANSWERS.get(struct.unpack(">i", message[1][:4])[0])
            if answer:
                sock.sendall(b"p" + struct.pack(">i", 4 + len(answer)) + answer)


def describe_error(body):
    fields = {chr(field[0]): field[1:].decode() for field in body.split(b"\x00") if field}
    return f"ErrorResponse C={fields.get('C')} M={fields.get('M')}"


def run_query(sock, query):
    """Runs `query` with the simple query protocol and returns its first row, or the error."""
    body = query.encode() + b"\x00"
    sock.sendall(b"Q" + struct.pack(">i", 4 + len(body)) + body)
    row = "no row"
    for message_type, body in read_until_ready(sock):
        if message_type == b"E":
            return describe_error(body)
        if message_type == b"D" and row == "no row":
            values = []
            pos = 2
            for _ in range(struct.unpack(">h", body[:2])[0]):
                (size,) = struct.unpack(">i", body[pos:pos + 4])
                values.append(body[pos + 4:pos + 4 + size].decode())
                pos += 4 + size
            row = "\t".join(values)
    return row


def login_and_query(port, user, check_query_log=False):
    """Logs in as `user` behind the PROXY header and returns the row of `QUERY`, or the error of the login."""
    sock = socket.create_connection(("127.0.0.1", port), timeout=60)
    sock.settimeout(60)
    try:
        payload = ("user\x00" + user + "\x00\x00").encode()
        sock.sendall(HEADER + struct.pack(">ii", 8 + len(payload), 196608) + payload)
        last = read_until_ready(sock)[-1]
        if last[0] == b"E":
            return describe_error(last[1])

        result = run_query(sock, QUERY)
        if check_query_log:
            flushed = run_query(sock, "SYSTEM FLUSH LOGS query_log")
            if flushed.startswith("ErrorResponse"):
                return flushed
            result += "\n" + user + " query_log\t" + run_query(sock, QUERY_LOG.format(port=sock.getsockname()[1]))
        return result
    finally:
        sock.close()


PORT = listening_port()
for name in ("forwarded_only", "local_only"):
    print(name, login_and_query(PORT, name, check_query_log=(name == "forwarded_only")), sep="\t")
EOF
