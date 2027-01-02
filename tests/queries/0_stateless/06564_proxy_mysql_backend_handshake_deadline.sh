#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: clickhouse-proxy is built on the silk fiber framework, which the fast build omits.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# When the proxy terminates the MySQL handshake, it reads the greeting of the backend itself. A backend that drip-feeds
# its greeting faster than the per-read timeout must not hold the connection past `handshake_timeout_ms`: the proxy
# closes the backend leg when the deadline of the client's handshake passes, and it stops promptly on `SIGTERM`.

DIR="${CLICKHOUSE_TMP}/06564_proxy"
rm -rf "$DIR"
mkdir -p "$DIR"

python3 - "$CLICKHOUSE_BINARY" "$DIR" <<'EOF'
import socket, struct, subprocess, sys, threading, time

binary, tmp = sys.argv[1], sys.argv[2]

CAPABILITIES = 0x200 | 0x8000 | 0x80000 | 0x1000000  # PROTOCOL_41, SECURE_CONNECTION, PLUGIN_AUTH, DEPRECATE_EOF

def packet(sequence_id, payload):
    return struct.pack('<I', len(payload))[:3] + bytes([sequence_id]) + payload

def read_exactly(conn, size):
    data = b''
    while len(data) < size:
        chunk = conn.recv(size - len(data))
        if not chunk:
            raise EOFError
        data += chunk
    return data

def read_packet(conn):
    header = read_exactly(conn, 4)
    return header[3], read_exactly(conn, header[0] | (header[1] << 8) | (header[2] << 16))

# A backend that sends a valid greeting one byte every 100 ms: about a minute for the whole packet.
backend = socket.socket()
backend.bind(('127.0.0.1', 0))
backend.listen(8)
backend_port = backend.getsockname()[1]
accepted = threading.Event()
closed_by_proxy = threading.Event()
stop = threading.Event()

def drip():
    conn, _ = backend.accept()
    accepted.set()
    scramble = b'0123456789abcdefghij'
    greeting = (b'\x0a' + b'8.0.0-' + b'x' * 500 + b'\0' + struct.pack('<I', 7) + scramble[:8] + b'\0'
        + struct.pack('<H', CAPABILITIES & 0xffff) + b'\x21' + struct.pack('<H', 2)
        + struct.pack('<H', CAPABILITIES >> 16) + bytes([21]) + b'\0' * 10
        + scramble[8:] + b'\0' + b'mysql_native_password\0')
    data = packet(0, greeting)
    try:
        for i in range(len(data)):
            if stop.wait(0.1):
                return
            conn.sendall(data[i:i + 1])
    except OSError:
        closed_by_proxy.set()
    finally:
        conn.close()

threading.Thread(target=drip, daemon=True).start()

def start_proxy():
    # A free port is picked by binding a socket and releasing it, so another process can take it
    # before the proxy binds it: the caller retries on a fresh port.
    probe = socket.socket()
    probe.bind(('127.0.0.1', 0))
    port = probe.getsockname()[1]
    probe.close()
    config = f'{tmp}/proxy_config.xml'
    with open(config, 'w') as f:
        f.write(f'''<clickhouse>
    <logger><level>information</level><console>1</console></logger>
    <proxy>
        <listen_host>127.0.0.1</listen_host>
        <handshake_timeout_ms>2000</handshake_timeout_ms>
        <listeners>
            <listener><protocol>mysql</protocol><port>{port}</port></listener>
        </listeners>
        <pools>
            <pool><name>p</name><backend><host>127.0.0.1</host><mysql_port>{backend_port}</mysql_port></backend></pool>
        </pools>
        <rules>
            <rule><user>alice</user><pool>p</pool></rule>
        </rules>
        <health_check><enabled>0</enabled></health_check>
    </proxy>
</clickhouse>
''')
    log = f'{tmp}/proxy.log'
    proc = subprocess.Popen([binary, 'proxy', '--config-file', config], stdout=open(log, 'w'), stderr=subprocess.STDOUT)
    # Wait for our own proxy to report its listener rather than probing the port: a probe can be
    # answered by another process that took the port, while our proxy is still starting and fails to bind.
    listening = f'Listening for mysql on 127.0.0.1:{port}'
    for _ in range(300):
        if proc.poll() is not None:
            return None, None
        with open(log, errors='replace') as f:
            if listening in f.read():
                return proc, port
        time.sleep(0.1)
    proc.kill()
    proc.wait()
    return None, None

proc, port = None, None
for _ in range(5):
    proc, port = start_proxy()
    if proc:
        break
if not proc:
    print('proxy did not start')
    sys.exit(1)

try:
    client = socket.create_connection(('127.0.0.1', port), timeout=60)
    sequence_id, _ = read_packet(client)
    head = struct.pack('<IIB', CAPABILITIES, 1 << 24, 33) + b'\0' * 23
    client.sendall(packet(sequence_id + 1, head + b'alice\0' + bytes([20]) + b'x' * 20 + b'mysql_native_password\0'))
    print('routed to the backend:', accepted.wait(timeout=30))
    # The handshake deadline (2 s) ends the client leg and the backend leg, long before the greeting is complete.
    print('backend leg closed by the deadline:', closed_by_proxy.wait(timeout=30))
    try:
        print('client leg closed:', client.recv(1) == b'')
    except OSError:
        print('client leg closed:', True)
    client.close()

    proc.terminate()
    try:
        print('stopped', proc.wait(timeout=30))
    except subprocess.TimeoutExpired:
        print('the proxy did not stop')
finally:
    stop.set()
    if proc.poll() is None:
        proc.kill()
    proc.wait()
EOF
