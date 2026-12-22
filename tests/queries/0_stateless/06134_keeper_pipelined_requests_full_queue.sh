#!/usr/bin/env bash
# Tags: no-fasttest
# Tag no-fasttest: starts `clickhouse keeper`, an entrypoint the fasttest build does not have.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Requests written with one socket write to a Keeper whose request and response queues are full with one request:
# every request must be answered, in order, on legacy connections and on connections that sent
# `EnablePipelinedRequests`. The queue limits are not hot-reloadable, hence the own Keeper.
if ! "$CLICKHOUSE_BINARY" help 2>&1 | grep -qF 'clickhouse keeper [args]'; then
    exit 0
fi

TMP_DIR="$(mktemp -d "${CLICKHOUSE_TMP}/keeper_pipelined_requests_full_queue.XXXXXX")"
KEEPER_PID=""

# The storage and log directories must outlive their process, so a keeper is waited for first.
function cleanup()
{
    [ -n "$KEEPER_PID" ] && { kill "$KEEPER_PID" 2>/dev/null; wait "$KEEPER_PID" 2>/dev/null; }
    rm -rf "$TMP_DIR"
}
trap cleanup EXIT

# Two free ports are needed, and keeper refuses a raft port equal to its own tcp_port, so none can be left at 0.
# They are random and retried on collision rather than probed (see 04936_keeper_handler_config_error.sh).
# The window avoids the ephemeral range.
read -r EPH_LOW EPH_HIGH <<< "$(cat /proc/sys/net/ipv4/ip_local_port_range 2>/dev/null)"
: "${EPH_LOW:=32768}" "${EPH_HIGH:=60999}"
WIN_LOW=1024; WIN_HIGH=$((EPH_LOW - 1))
if [ "$((EPH_LOW - 1024))" -lt "$((65535 - EPH_HIGH))" ]; then WIN_LOW=$((EPH_HIGH + 1)); WIN_HIGH=65535; fi

WIN_SLOTS=$(((WIN_HIGH - 1 - WIN_LOW) / 2 + 1))
if [ "$WIN_SLOTS" -lt 256 ]; then
    WIN_LOW=1024; WIN_HIGH=65535; WIN_SLOTS=$(((WIN_HIGH - 1 - WIN_LOW) / 2 + 1))
fi

# The private log of this process names the client port once this process holds the socket, so a keeper of another
# copy of the test that drew the same ports is never spoken to. A keeper that loses the bind race exits, `tail --pid`
# ends the wait, and the next ports are drawn.
OWNED=0
for _ in $(seq 1 10); do
    PORT_BASE=$((WIN_LOW + RANDOM % WIN_SLOTS * 2))
    KEEPER_PORT=$PORT_BASE
    rm -rf "${TMP_DIR}/coordination" "${TMP_DIR}/keeper.err.log"; : > "${TMP_DIR}/keeper.log"
    cat > "${TMP_DIR}/keeper_config.xml" <<EOF
<clickhouse><listen_host>127.0.0.1</listen_host>
    <logger><level>information</level><console>0</console>
        <log>${TMP_DIR}/keeper.log</log><errorlog>${TMP_DIR}/keeper.err.log</errorlog></logger>
    <keeper_server>
        <server_id>1</server_id><tcp_port>${KEEPER_PORT}</tcp_port>
        <log_storage_path>${TMP_DIR}/coordination/log</log_storage_path>
        <snapshot_storage_path>${TMP_DIR}/coordination/snapshots</snapshot_storage_path>
        <coordination_settings><force_sync>false</force_sync>
            <max_request_queue_bytes_size>0</max_request_queue_bytes_size>
            <max_response_queue_bytes_size>0</max_response_queue_bytes_size>
            <operation_timeout_ms>2000</operation_timeout_ms>
            <session_timeout_ms>30000</session_timeout_ms>
            <raft_logs_level>warning</raft_logs_level><heart_beat_interval_ms>100</heart_beat_interval_ms>
            <election_timeout_lower_bound_ms>200</election_timeout_lower_bound_ms>
            <election_timeout_upper_bound_ms>400</election_timeout_upper_bound_ms></coordination_settings>
        <raft_configuration><server><id>1</id><hostname>127.0.0.1</hostname>
            <port>$((PORT_BASE + 1))</port></server></raft_configuration>
    </keeper_server>
</clickhouse>
EOF

    "$CLICKHOUSE_BINARY" keeper --config="${TMP_DIR}/keeper_config.xml" > "${TMP_DIR}/keeper.out" 2>&1 &
    KEEPER_PID=$!
    timeout 60 grep -qF "Listening for Keeper (tcp): 127.0.0.1:${KEEPER_PORT}" \
        <(tail -n +1 -f --pid="$KEEPER_PID" "${TMP_DIR}/keeper.log") && kill -0 "$KEEPER_PID" 2>/dev/null && OWNED=1 && break
    kill "$KEEPER_PID" 2>/dev/null
    wait "$KEEPER_PID" 2>/dev/null
    KEEPER_PID=""
done

if [ "$OWNED" != 1 ]; then
    echo "keeper did not start" >&2
    cat "${TMP_DIR}/keeper.out" "${TMP_DIR}/keeper.err.log" >&2 2>/dev/null; exit 1
fi

KEEPER_PORT=$KEEPER_PORT python3 - <<'EOF'
import os
import socket
import struct
import time

OP_EXISTS = 3
OP_ENABLE_PIPELINED_REQUESTS = 509


def recv_exact(s, n):
    data = b""
    while len(data) < n:
        chunk = s.recv(n - len(data))
        if not chunk:
            return None
        data += chunk
    return data


class Session:
    def __init__(self):
        self.next_xid = 1
        # The handshake is refused until Keeper has a leader: the session id in the answer is 0.
        deadline = time.monotonic() + 60
        while True:
            self.s = socket.create_connection(("127.0.0.1", int(os.environ["KEEPER_PORT"])), timeout=120)
            self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
            # handshake length 45, protocol version, last zxid, timeout ms, session id, password, read only
            self.s.sendall(struct.pack("!iiqiqi", 45, 0, 0, 30000, 0, 16) + b"\x00" * 17)
            handshake = recv_exact(self.s, 40)
            if handshake is not None and struct.unpack("!q", handshake[12:20])[0] != 0:
                return
            self.s.close()
            if time.monotonic() > deadline:
                raise RuntimeError("Keeper refused the handshake")
            time.sleep(0.1)

    def request(self, op_num, body):
        xid = self.next_xid
        self.next_xid += 1
        payload = struct.pack("!ii", xid, op_num) + body
        return xid, struct.pack("!i", len(payload)) + payload

    def send(self, data):
        try:
            self.s.sendall(data)
        except OSError:
            pass

    def receive(self):
        """Returns (xid, error) of the next response, or None if the connection is closed."""
        try:
            header = recv_exact(self.s, 4)
            if header is None:
                return None
            response = recv_exact(self.s, struct.unpack("!i", header)[0])
        except OSError:
            return None
        if response is None:
            return None
        return struct.unpack("!iqi", response[:16])[0::2]

    def check(self, name, xids):
        received = []
        errors = []
        while len(received) < len(xids):
            response = self.receive()
            if response is None:
                break
            received.append(response[0])
            errors.append(response[1])
        if received == xids and all(error == 0 for error in errors):
            print(f"{name}: {len(xids)} responses in order")
        else:
            print(f"{name}: expected {len(xids)} responses in order, received xids {received} with errors {errors}")

    def batches(self, name):
        for count in [64, 200]:
            xids = []
            data = b""
            for _ in range(count):
                # `exists` of "/", no watch
                xid, request = self.request(OP_EXISTS, struct.pack("!i", 1) + b"/" + b"\x00")
                xids.append(xid)
                data += request
            self.send(data)
            self.check(f"{name}, {count} requests", xids)


session = Session()
session.batches("legacy")
session.s.close()

session = Session()
xid, data = session.request(OP_ENABLE_PIPELINED_REQUESTS, b"")
session.send(data)
session.check("pipelined, opt-in", [xid])
session.batches("pipelined")
session.s.close()
EOF
