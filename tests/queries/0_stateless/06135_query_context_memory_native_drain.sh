#!/usr/bin/env bash
# Tags: no-sanitizers
# Requires the allocation interceptors that sanitizer builds replace.

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

set -e
python3 - <<'PYTHON'
import os
import shlex
import socket
import struct
import subprocess
import time
import uuid

client = shlex.split(os.environ['CLICKHOUSE_CLIENT'])
user = 'context_drain_' + uuid.uuid4().hex
revision = 54452


def context_payload(size, marker):
    # This unused `String` setting keeps the full payload in `Context`. Its synthetic credential
    # is masked in `session_log`, which otherwise retains the payload again on every login.
    prefix = 'http://user:'
    suffix = '@context.invalid/' + marker
    return prefix + 'x' * (size - len(prefix) - len(suffix)) + suffix


def admin(query, **settings):
    args = client + ['--max_query_size=16777216', '--log_queries=0']
    args += [f'--{key}={value}' for key, value in settings.items()]
    result = subprocess.run(args, input=query, text=True, capture_output=True, timeout=60)
    assert result.returncode == 0, result.stderr
    return result.stdout.strip()


def varuint(value):
    result = bytearray()
    while value >= 128:
        result.append((value & 127) | 128)
        value >>= 7
    return bytes(result) + bytes([value])

def string(value):
    data = value.encode()
    return varuint(len(data)) + data

def read_uint(stream):
    value = shift = 0
    while True:
        byte = stream.read(1)
        assert byte, 'Unexpected end of Native response'
        value |= (byte[0] & 127) << shift
        if byte[0] < 128:
            return value
        shift += 7

def read_string(stream):
    size = read_uint(stream)
    data = stream.read(size)
    assert len(data) == size, 'Truncated Native string'
    return data.decode()


def check_drain(query, limit, expected_code, closes):
    query_id = uuid.uuid4().hex
    with socket.create_connection((os.environ['CLICKHOUSE_HOST'], int(os.environ['CLICKHOUSE_PORT_TCP'])), timeout=60) as sock:
        with sock.makefile('rb') as stream:
            sock.sendall(varuint(0) + string('context-drain-test') + varuint(22) + varuint(3)
                         + varuint(revision) + string('default') + string(user) + string(''))
            assert read_uint(stream) == 0, 'Expected Server::Hello'
            read_string(stream)
            for _ in range(3):
                read_uint(stream)
            read_string(stream)  # timezone
            read_string(stream)  # display name
            read_uint(stream)  # version patch

            info = (b'\x01' + string(user) + string(query_id) + string('127.0.0.1:9000')
                    + struct.pack('<Q', int(time.time() * 1_000_000)) + b'\x01'
                    + string('test') + string('localhost') + string('context-drain-test')
                    + varuint(22) + varuint(3) + varuint(revision) + string('')
                    + varuint(0) + varuint(1) + b'\x00')
            settings = dict(max_memory_usage=limit, max_untracked_memory=0, url_base='', log_comment='',
                            send_logs_level='none', send_profile_events=0, log_queries=0)
            encoded = b''.join(string(name) + varuint(1) + string(str(value)) for name, value in settings.items())
            sock.sendall(varuint(1) + string(query_id) + info + encoded + string('')
                         + string('') + varuint(2) + varuint(0) + string(query))

            # Read the original error before sending input that the server must drain.
            assert read_uint(stream) == 2, 'Expected Server::Exception'
            code = struct.unpack('<i', stream.read(4))[0]
            read_string(stream)  # name
            message = read_string(stream)
            read_string(stream)  # stack trace
            assert stream.read(1) == b'\x00', 'Unexpected nested exception'
            assert code == expected_code, (code, message)
            if closes:
                assert 'Query memory limit exceeded during query setup' in message, message

            # Uncompressed UInt8 block at a revision predating custom serialization flags.
            size = 16 * 1024 * 1024
            block = (varuint(2) + string('external') + b'\x00' + varuint(1) + varuint(size)
                     + string('x') + string('UInt8') + b'x' * size)
            try:
                # End the Data sequence, then check whether the connection is reusable with Ping.
                sock.sendall(block + b'\x02\x00\x00\x00\x00' + varuint(4))
                response = stream.read(1)
            except (BrokenPipeError, ConnectionResetError):
                response = b''
            assert response == (b'' if closes else b'\x04'), (closes, response)


admin(f"CREATE USER {user} SETTINGS url_base='" + context_payload(8 * 1024 * 1024, user) + "'")
try:
    admin(f'GRANT SELECT ON *.* TO {user}')
    # The control proves that the same block is valid and can be drained after an error.
    check_drain('SELECT (', 64 * 1024 * 1024, 62, closes=False)
    print('Valid trailing Native block is drained after a syntax error')
    # Error reporting is protected, but deserializing untrusted input must enforce memory limits.
    check_drain('SELECT 1', 4 * 1024 * 1024, 241, closes=True)
    print('Oversized trailing Native block closes the rejected query connection')
    assert admin('SELECT 1', user=user) == '1'
    print('Subsequent Native query succeeds')
finally:
    admin(f'DROP USER {user}')
PYTHON
