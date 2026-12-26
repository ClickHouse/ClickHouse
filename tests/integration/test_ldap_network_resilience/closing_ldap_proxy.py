#!/usr/bin/env python3
"""TCP proxy for the referral test: complete the anonymous bind, then reset the connection on search."""

import os
import socket
import struct
import threading

LISTEN_ADDRESS = ("127.0.0.1", 1389)
PID_FILE = "/tmp/closing_ldap_proxy.pid"
READY_FILE = "/tmp/closing_ldap_proxy.ready"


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


def bind_success_response(message_id):
    content = b"\x02" + bytes([len(message_id)]) + message_id
    content += b"\x61\x07\x0a\x01\x00\x04\x00\x04\x00"
    return b"\x30" + bytes([len(content)]) + content


def handle_connection(client):
    try:
        client.settimeout(10)
        while True:
            body = read_ldap_message(client)
            if body is None or len(body) < 4 or body[0] != 0x02:
                return
            id_length = body[1]
            message_id = body[2 : 2 + id_length]
            operation = body[2 + id_length]
            if operation == 0x60:  # BindRequest
                client.sendall(bind_success_response(message_id))
                continue
            # SearchRequest: close the connection while its response is awaited.
            if operation == 0x63:
                client.setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
                )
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
