#!/usr/bin/env bash
# Tags: no-fasttest
# no-fasttest: clickhouse-proxy is built on the silk fiber framework, which the fast build omits.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# When the proxy terminates the MySQL handshake, it mediates only `mysql_native_password`, and it relays the command
# phase byte for byte. A backend that asks for another authentication method, or that does not support
# `CLIENT_DEPRECATE_EOF` (which the greeting of the proxy has offered to the client before the backend was chosen),
# cannot serve the session: the client gets an error instead of a request it would answer in vain, or of
# result sets framed differently than it negotiated.

DIR="${CLICKHOUSE_TMP}/06134_proxy"
rm -rf "$DIR"
mkdir -p "$DIR"

python3 - "$CLICKHOUSE_BINARY" "$DIR" <<'EOF'
import socket, struct, subprocess, sys, threading, time

binary, tmp = sys.argv[1], sys.argv[2]

CLIENT_PROTOCOL_41 = 0x200
CLIENT_SECURE_CONNECTION = 0x8000
CLIENT_PLUGIN_AUTH = 0x80000
CLIENT_DEPRECATE_EOF = 0x1000000
CAPABILITIES = CLIENT_PROTOCOL_41 | CLIENT_SECURE_CONNECTION | CLIENT_PLUGIN_AUTH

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

# Fake backends, one per behaviour. Each greets with its capabilities and answers the login as it is told.
def serve_connection(conn, capabilities, login_answer):
    try:
        scramble = b'0123456789abcdefghij'
        greeting = (b'\x0a' + b'8.0.0-fake\0' + struct.pack('<I', 7) + scramble[:8] + b'\0'
            + struct.pack('<H', capabilities & 0xffff) + b'\x21' + struct.pack('<H', 2)
            + struct.pack('<H', capabilities >> 16) + bytes([21]) + b'\0' * 10
            + scramble[8:] + b'\0' + b'mysql_native_password\0')
        conn.sendall(packet(0, greeting))
        sequence_id, _ = read_packet(conn)
        conn.sendall(packet(sequence_id + 1, login_answer))
        while True:
            sequence_id, command = read_packet(conn)
            conn.sendall(packet(sequence_id + 1, b'echo: ' + command[1:]))
    except (EOFError, OSError):
        pass
    conn.close()

def start_backend(capabilities, login_answer):
    server = socket.socket()
    server.bind(('127.0.0.1', 0))
    server.listen(16)
    def serve():
        while True:
            conn, _ = server.accept()
            conn.settimeout(60)
            threading.Thread(target=serve_connection, args=(conn, capabilities, login_answer), daemon=True).start()
    threading.Thread(target=serve, daemon=True).start()
    return server.getsockname()[1]

OK = b'\x00\x00\x00\x02\x00\x00\x00'
SWITCH_TO_SHA256 = b'\xfe' + b'sha256_password\0' + b'0123456789abcdefghij\0'

backends = {
    'switch': start_backend(CAPABILITIES | CLIENT_DEPRECATE_EOF, SWITCH_TO_SHA256),
    'eof': start_backend(CAPABILITIES, OK),
    'good': start_backend(CAPABILITIES | CLIENT_DEPRECATE_EOF, OK),
}

def start_proxy():
    # A free port is picked by binding a socket and releasing it, so another process can take it
    # before the proxy binds it: the caller retries on a fresh port.
    probe = socket.socket()
    probe.bind(('127.0.0.1', 0))
    port = probe.getsockname()[1]
    probe.close()
    pools = ''.join(f'''
            <pool>
                <name>{name}</name>
                <backend><host>127.0.0.1</host><mysql_port>{backend_port}</mysql_port></backend>
            </pool>''' for name, backend_port in backends.items())
    rules = ''.join(f'''
            <rule><user>user_{name}</user><pool>{name}</pool></rule>''' for name in backends)
    config = f'{tmp}/proxy_config.xml'
    with open(config, 'w') as f:
        f.write(f'''<clickhouse>
    <logger><level>information</level><console>1</console></logger>
    <proxy>
        <listen_host>127.0.0.1</listen_host>
        <listeners>
            <listener><protocol>mysql</protocol><port>{port}</port></listener>
        </listeners>
        <pools>{pools}
        </pools>
        <rules>{rules}
        </rules>
        <health_check><enabled>0</enabled></health_check>
    </proxy>
</clickhouse>
''')
    log = f'{tmp}/proxy.log'
    proc = subprocess.Popen([binary, 'proxy', '--config-file', config],
        stdout=open(log, 'w'), stderr=subprocess.STDOUT)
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
    sys.exit(0)

def describe(payload):
    if payload[:1] == b'\x00':
        return 'OK'
    if payload[:1] == b'\xff':
        # ERR: header, code (2), '#', SQL state (5), message.
        return 'ERR: ' + payload[9:].decode(errors='replace')
    return f'unexpected packet 0x{payload[0]:02x}'

def session(name):
    print(f'{name}:')
    conn = socket.create_connection(('127.0.0.1', port), timeout=60)
    sequence_id, _ = read_packet(conn)
    head = struct.pack('<IIB', CAPABILITIES | CLIENT_DEPRECATE_EOF, 1 << 24, 33) + b'\0' * 23
    sequence_id += 1
    conn.sendall(packet(sequence_id, head + f'user_{name}\0'.encode() + bytes([20]) + b'x' * 20 + b'mysql_native_password\0'))

    sequence_id, payload = read_packet(conn)
    if payload[:1] == b'\xfe':
        # The auth switch of the proxy to the scramble of the backend.
        conn.sendall(packet(sequence_id + 1, b'y' * 20))
        sequence_id, payload = read_packet(conn)
    print('  login:', describe(payload))
    if payload[:1] == b'\x00':
        conn.sendall(packet(0, b'\x03SELECT 1'))
        _, payload = read_packet(conn)
        print('  answer:', payload == b'echo: SELECT 1')
    conn.close()

try:
    for name in backends:
        session(name)
finally:
    proc.kill()
    proc.wait()
EOF
