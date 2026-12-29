#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: starts a further server process, which the fast test image does not carry.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# With `postgresql_cleartext_password_authentication`, the PostgreSQL protocol asks every client for its
# password and checks it as the native and HTTP protocols do: a user logs in with whatever password
# method it has, and the first reply is the same for every user name, whether or not the user exists.

work="${CLICKHOUSE_TMP}/${CLICKHOUSE_DATABASE}_postgresql_cleartext_password"
rm -rf "$work" && mkdir -p "$work"
touch "$work/server.log"   # the waiting loop below reads the log from the first moment on

pid=""
cleanup() { [ -n "$pid" ] && kill "$pid" 2>/dev/null; wait 2>/dev/null; rm -rf "$work"; }
trap cleanup EXIT

sha256_hex=$(printf '%s' 'pass' | sha256sum | cut -d' ' -f1)
double_sha1_hex=$(printf '%s' 'pass' | sha1sum | cut -d' ' -f1 | xxd -r -p | sha1sum | cut -d' ' -f1)

# `<port>0</port>` leaves the port to the OS, so copies of this test do not collide on one.
cat > "$work/config.xml" <<EOF
<clickhouse>
    <logger><level>information</level><log>$work/server.log</log><errorlog>$work/server.err.log</errorlog><console>0</console></logger>
    <listen_host>127.0.0.1</listen_host>
    <path>$work/data/</path><tmp_path>$work/data/tmp/</tmp_path><user_files_path>$work/data/user_files/</user_files_path>
    <postgresql_cleartext_password_authentication>1</postgresql_cleartext_password_authentication>
    <protocols>
        <postgres><type>postgres</type><host>127.0.0.1</host><port>0</port><description>PostgreSQL with cleartext passwords</description></postgres>
    </protocols>
    <users>
        <user_sha256><password_sha256_hex>$sha256_hex</password_sha256_hex><profile>default</profile><quota>default</quota><networks><ip>127.0.0.1</ip></networks></user_sha256>
        <user_double_sha1><password_double_sha1_hex>$double_sha1_hex</password_double_sha1_hex><profile>default</profile><quota>default</quota><networks><ip>127.0.0.1</ip></networks></user_double_sha1>
        <user_plaintext><password>pass</password><profile>default</profile><quota>default</quota><networks><ip>127.0.0.1</ip></networks></user_plaintext>
        <user_no_password><no_password/><profile>default</profile><quota>default</quota><networks><ip>127.0.0.1</ip></networks></user_no_password>
    </users>
    <profiles><default/></profiles><quotas><default/></quotas>
</clickhouse>
EOF

$CLICKHOUSE_BINARY server --config-file="$work/config.xml" > "$work/stdout.log" 2>&1 &
pid=$!

python3 - "$work/server.log" <<'EOF'
import re, socket, struct, sys, time

LOG = sys.argv[1]               # the log of the server, which names the port of the listener
STEP = 1.0 / 50                 # between two reads of the log below, which waits for a condition


def listening_port():
    """The port the OS gave to the listener, from the line the server logs about it."""
    deadline = time.time() + 60
    while time.time() < deadline:
        log = open(LOG, "rb").read().decode("utf-8", "replace")
        found = re.search(r"PostgreSQL with cleartext passwords: 127\.0\.0\.1:([0-9]+)", log)
        if found:
            return int(found.group(1))
        time.sleep(STEP)
    raise RuntimeError("the server did not start the PostgreSQL listener")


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


def describe(message):
    message_type, body = message
    if message_type == b"E":
        fields = {chr(field[0]): field[1:].decode() for field in body.split(b"\x00") if field}
        return f"ErrorResponse C={fields.get('C')} M={fields.get('M')}"
    if message_type == b"R":
        return f"AuthenticationRequest {struct.unpack('>i', body[:4])[0]}"
    return f"unexpected {message_type!r}"


def login(port, user, password=None):
    """The first reply to a `StartupMessage` for the user and, if a password is given, the reply to it."""
    sock = socket.create_connection(("127.0.0.1", port), timeout=60)
    sock.settimeout(60)
    try:
        payload = ("user\x00" + user + "\x00\x00").encode()
        sock.sendall(struct.pack(">ii", 8 + len(payload), 196608) + payload)
        first = describe(read_message(sock))
        if password is None:
            return first, None
        body = password.encode() + b"\x00"
        sock.sendall(b"p" + struct.pack(">i", 4 + len(body)) + body)
        return first, describe(read_message(sock))
    finally:
        sock.close()


PORT = listening_port()
USERS = ["user_sha256", "user_double_sha1", "user_plaintext", "user_no_password", "user_that_does_not_exist"]

first_replies = {user: login(PORT, user)[0] for user in USERS}
for user in USERS:
    print("first reply", user, first_replies[user], sep="\t")
print("all first replies identical:", len(set(first_replies.values())) == 1)

for user in USERS:
    print("right password", user, login(PORT, user, "pass")[1], sep="\t")
for user in USERS:
    print("wrong password", user, login(PORT, user, "wrong")[1], sep="\t")
EOF
