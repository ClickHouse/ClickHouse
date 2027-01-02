#!/usr/bin/env python3
"""TCP proxy for the breaker recovery test.

The first connection holds its bind request until the release file appears, answers it with a
bind success and then resets the connection on the first search request. The second connection
is reset immediately. Later connections are forwarded to the real LDAP server.
"""

import os
import socket
import struct
import threading
import time

LISTEN_ADDRESS = ("127.0.0.1", 2391)
UPSTREAM_ADDRESS = ("openldap", 1389)
PID_FILE = "/tmp/bind_search_failure_proxy.pid"
READY_FILE = "/tmp/bind_search_failure_proxy.ready"
HELD_FILE = "/tmp/bind_search_failure_proxy.bind_held"
RELEASE_FILE = "/tmp/bind_search_failure_proxy.release"


def recv_exact(sock, size):
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            return None
        data += chunk
    return data


def read_ldap_message(sock):
    header = recv_exact(sock, 2)
    if header is None or header[0] != 0x30:
        return None
    length = header[1]
    if length & 0x80:
        extra = recv_exact(sock, length & 0x7F)
        if extra is None:
            return None
        header += extra
        length = int.from_bytes(extra, "big")
    body = recv_exact(sock, length)
    if body is None:
        return None
    return body


def parse_message(body):
    if body is None or len(body) < 4 or body[0] != 0x02:
        return None
    id_length = body[1]
    message_id = body[2 : 2 + id_length]
    operation = body[2 + id_length]
    return message_id, operation


def bind_success_response(message_id):
    content = b"\x02" + bytes([len(message_id)]) + message_id
    content += b"\x61\x07\x0a\x01\x00\x04\x00\x04\x00"
    return b"\x30" + bytes([len(content)]) + content


def reset_connection(sock):
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0))
    sock.close()


def forward(source, target):
    try:
        while True:
            data = source.recv(65536)
            if not data:
                break
            target.sendall(data)
    except OSError:
        pass
    finally:
        try:
            target.shutdown(socket.SHUT_WR)
        except OSError:
            pass


def hold_bind_and_fail_search(client):
    try:
        client.settimeout(30)
        parsed = parse_message(read_ldap_message(client))
        if parsed is None:
            return
        message_id, operation = parsed
        if operation != 0x60:
            return
        with open(HELD_FILE, "w") as held_file:
            held_file.write("1")
        while not os.path.exists(RELEASE_FILE):
            time.sleep(0.05)
        client.sendall(bind_success_response(message_id))
        while True:
            parsed = parse_message(read_ldap_message(client))
            if parsed is None:
                return
            _, operation = parsed
            if operation == 0x63:
                client.setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
                )
                return
    except OSError:
        pass
    finally:
        client.close()


def forward_connection(client):
    try:
        upstream = socket.create_connection(UPSTREAM_ADDRESS)
    except OSError:
        client.close()
        return
    threading.Thread(target=forward, args=(client, upstream), daemon=True).start()
    forward(upstream, client)
    upstream.close()
    client.close()


def main():
    with open(PID_FILE, "w") as pid_file:
        pid_file.write(str(os.getpid()))
    for path in (READY_FILE, HELD_FILE, RELEASE_FILE):
        try:
            os.remove(path)
        except FileNotFoundError:
            pass

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(LISTEN_ADDRESS)
    server.listen()
    with open(READY_FILE, "w") as ready_file:
        ready_file.write("1")

    connection_index = 0
    while True:
        client, _ = server.accept()
        connection_index += 1
        if connection_index == 1:
            target = hold_bind_and_fail_search
        elif connection_index == 2:
            target = reset_connection
        else:
            target = forward_connection
        threading.Thread(target=target, args=(client,), daemon=True).start()


if __name__ == "__main__":
    main()
