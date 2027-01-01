#!/usr/bin/env python3
"""TCP server for the oversized password test.

Closes the connection when a client sends a bind request whose encoded message exceeds
MAX_INCOMING_SIZE, emulating a directory configured with a small incoming message limit.
Small bind requests are answered with a bind success.
"""

import os
import socket
import struct
import threading

LISTEN_ADDRESS = ("127.0.0.1", 2392)
PID_FILE = "/tmp/oversized_bind_proxy.pid"
READY_FILE = "/tmp/oversized_bind_proxy.ready"
MAX_INCOMING_SIZE = 4096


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


def handle_connection(client):
    try:
        client.settimeout(10)
        while True:
            body = read_ldap_message(client)
            if body is None:
                return
            if len(body) > MAX_INCOMING_SIZE:
                client.setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
                )
                return
            parsed = parse_message(body)
            if parsed is None:
                return
            message_id, operation = parsed
            if operation == 0x60:
                client.sendall(bind_success_response(message_id))
                continue
            if operation == 0x42:
                return
            return
    except OSError:
        pass
    finally:
        client.close()


def main():
    with open(PID_FILE, "w") as pid_file:
        pid_file.write(str(os.getpid()))
    try:
        os.remove(READY_FILE)
    except FileNotFoundError:
        pass

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(LISTEN_ADDRESS)
    server.listen()
    with open(READY_FILE, "w") as ready_file:
        ready_file.write("1")

    while True:
        client, _ = server.accept()
        threading.Thread(
            target=handle_connection, args=(client,), daemon=True
        ).start()


if __name__ == "__main__":
    main()
