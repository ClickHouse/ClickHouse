#!/usr/bin/env bash
# Tags: zookeeper, no-parallel
# Tag no-parallel: every copy keeps ~8 MB queued for a blocked connection, and concurrent copies exceed Keeper's server-wide response budget (`max_response_queue_bytes_size`) and stall each other

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# A Keeper session is sent more responses than its signal pipe can hold while its handler is busy
# (here: blocked reading an incomplete request). Every response must still be delivered.

python3 - <<'EOF'
import os
import socket
import struct
import time

HOST = os.environ["CLICKHOUSE_HOST"]
PORT = int(os.environ["CLICKHOUSE_PORT_KEEPER"])
ROOT = ("/" + os.environ["CLICKHOUSE_TEST_ZOOKEEPER_PREFIX"] + "_pipe").encode()

WATCH_XID = -1
SETS_PER_MULTI = 1000


def string(data):
    return struct.pack("!i", len(data)) + data


def request(xid, op, body):
    payload = struct.pack("!ii", xid, op) + body
    return struct.pack("!i", len(payload)) + payload


def recv_exact(s, n):
    data = b""
    while len(data) < n:
        chunk = s.recv(n - len(data))
        if not chunk:
            raise EOFError("connection closed")
        data += chunk
    return data


def recv_frame(s):
    length = struct.unpack("!i", recv_exact(s, 4))[0]
    frame = recv_exact(s, length)
    xid, _zxid, error = struct.unpack("!iqi", frame[:16])
    return xid, error


def connect():
    s = socket.create_connection((HOST, PORT), timeout=120)
    # handshake length 45, protocol version 0, last zxid, timeout ms, session id, password, read only
    s.sendall(struct.pack("!iiqiqi", 45, 0, 0, 100000, 0, 16) + b"\x00" * 17)
    recv_exact(s, 40)
    return s


def call(s, xid, op, body):
    s.sendall(request(xid, op, body))
    while True:
        reply_xid, error = recv_frame(s)
        if reply_xid == xid:
            return error


# Keeper never resizes its pipe, and a pipe that was not resized holds at most 16 pages, so this many responses overflow it.
pipe_capacity = 16 * os.sysconf("SC_PAGE_SIZE")
multis = (pipe_capacity + 10000 + SETS_PER_MULTI - 1) // SETS_PER_MULTI

# Watcher: a persistent watch on ROOT (AddWatch = 106, mode PERSISTENT = 0), allowed on a missing node.
w = connect()
assert call(w, 1, 106, string(ROOT) + struct.pack("!i", 0)) == 0

# Send only the length of an Exists request (Exists = 3, no watch), so the handler blocks reading the rest.
exists = request(2, 3, string(ROOT) + b"\x00")
w.sendall(exists[:4])
time.sleep(0.2)

# Writer: create ROOT (Create = 1, world:anyone ALL), then Multi (14) requests of Set (5); every Set fires the watch.
c = connect()
acl = struct.pack("!ii", 1, 31) + string(b"world") + string(b"anyone")
assert call(c, 1, 1, string(ROOT) + string(b"") + acl + struct.pack("!i", 0)) == 0
set_op = struct.pack("!i?i", 5, False, -1) + string(ROOT) + string(b"") + struct.pack("!i", -1)
multi = set_op * SETS_PER_MULTI + struct.pack("!i?i", -1, True, -1)
for i in range(multis):
    assert call(c, 2 + i, 14, multi) == 0

# The watch notifications of a request are queued before its reply, so all of them are queued now.
w.sendall(exists[4:])
w.settimeout(10)
notifications = 0
received = False
try:
    while True:
        xid, _ = recv_frame(w)
        if xid == WATCH_XID:
            notifications += 1
        elif xid == 2:
            received = True
            break
except (socket.timeout, EOFError):
    pass
w.close()

expected = 1 + multis * SETS_PER_MULTI
print("notifications:", "all" if notifications == expected else notifications)
print("response:", "received" if received else "missing")

# Remove = 2, any version.
call(c, 2 + multis, 2, string(ROOT) + struct.pack("!i", -1))
c.close()
EOF
