#!/usr/bin/env bash

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# `bind_host` names the source address a connection to the server is made from: "The source address
# to use when connecting to the remote server from this node. IPv4 address only supported."
# (the `bind_host` row of docs/reference/engines/table-engines/special/distributed.mdx).
#
# Given neither a port nor a TLS mode, the client probes the plain and the secure port at once and
# uses whichever answers first; `bind_host` applies to those probe sockets, which are bound to that
# source address before they connect. The two outcomes of such a bind are checked here through the
# error code the client reports, because that is all the user sees when no port answers:
#
#   * a source address that is not assigned to this host cannot be bound, so no probe is ever
#     started and the failure is a plain NETWORK_ERROR;
#   * a bindable source address leaves both probes waiting for an answer instead, so a destination
#     that never answers is bounded by `connect_timeout` and the failure is SOCKET_TIMEOUT.
#
# `bind_host`, `tcp_port` and `tcp_port_secure` are read from the client configuration only
# (`ConnectionParameters`), hence the --config-file. $CLICKHOUSE_CLIENT cannot be used either:
# shell_config.sh puts --port and --no-secure into CLICKHOUSE_CLIENT_OPT, and each of them turns
# the port probing off.

tmp_prefix=$CLICKHOUSE_TMP/ports_probe_${CLICKHOUSE_DATABASE}
holder_pid=

function cleanup()
{
    [ -n "$holder_pid" ] && kill "$holder_pid" 2>/dev/null
    rm -f "$tmp_prefix".unassigned.xml "$tmp_prefix".any.xml "$tmp_prefix".ports
}
trap cleanup EXIT

# 192.0.2.1 is RFC 5737 TEST-NET-1, so it is never assigned to an interface and cannot be bound.
# The bind fails locally, before any packet is sent, so no route to that address is ever needed.
cat > "$tmp_prefix".unassigned.xml <<'EOF'
<config>
    <bind_host>192.0.2.1</bind_host>
</config>
EOF

echo "-- source address not assigned to this host: nothing is probed"
$CLICKHOUSE_CLIENT_BINARY --config-file "$tmp_prefix".unassigned.xml --host 127.0.0.1 \
    --connect_timeout 1 -q "SELECT 1" 2>&1 | grep -o -m1 -e NETWORK_ERROR -e SOCKET_TIMEOUT

# Two loopback ports that answer nothing, held by the process below: each is a listening socket
# whose accept queue is full, and the kernel drops a TCP SYN that arrives at a listening socket with
# a full accept queue. A connection to either port therefore stays unanswered for as long as the
# holder lives, without depending on any address being unroutable or on any firewall. Both ports
# are needed: whichever of the two answered would end the probe.
mkfifo "$tmp_prefix".ports
python3 -u -c '
import signal, socket, sys

listeners = []
fillers = []
for _ in range(2):
    listener = socket.socket()
    listener.bind(("127.0.0.1", 0))
    listener.listen(1)
    # A backlog of 1 takes two connections before the accept queue counts as full, and nothing
    # here ever accepts one, so the queue stays full for the whole run.
    for _ in range(2):
        filler = socket.socket()
        filler.settimeout(2)
        try:
            filler.connect(listener.getsockname())
        except OSError:
            break  # Already full, on a kernel that counts the queue differently.
        fillers.append(filler)
    listeners.append(listener)

for listener in listeners:
    print(listener.getsockname()[1])
sys.stdout.flush()
signal.pause()
' > "$tmp_prefix".ports &
holder_pid=$!

# Opening the pipe waits for the holder, so the ports are read exactly once they exist.
{ read -r plain_port; read -r secure_port; } < "$tmp_prefix".ports

# The wildcard address is bindable everywhere and leaves the choice of the source address to the
# kernel, so it separates the failure above from the mere presence of a `bind_host`.
cat > "$tmp_prefix".any.xml <<EOF
<config>
    <bind_host>0.0.0.0</bind_host>
    <tcp_port>$plain_port</tcp_port>
    <tcp_port_secure>$secure_port</tcp_port_secure>
</config>
EOF

echo "-- bindable source address, no answer from either port: the probes wait out the timeout"
$CLICKHOUSE_CLIENT_BINARY --config-file "$tmp_prefix".any.xml --host 127.0.0.1 \
    --connect_timeout 1 -q "SELECT 1" 2>&1 | grep -o -m1 -e NETWORK_ERROR -e SOCKET_TIMEOUT
