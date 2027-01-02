#!/usr/bin/env python3
"""Minimal TCP proxy that delays responses from the LDAP server to exercise signal handling."""

import os
import socket
import threading
import time

LISTEN_ADDRESS = ("127.0.0.1", 2389)
UPSTREAM_ADDRESS = ("openldap", 1389)
RESPONSE_DELAY_SECONDS = 2.0
PID_FILE = "/tmp/slow_ldap_proxy.pid"


def forward(source, target, delay):
    try:
        while True:
            data = source.recv(65536)
            if not data:
                break
            if delay:
                time.sleep(delay)
            target.sendall(data)
    except OSError:
        pass
    finally:
        try:
            target.shutdown(socket.SHUT_WR)
        except OSError:
            pass


def handle_connection(client):
    try:
        upstream = socket.create_connection(UPSTREAM_ADDRESS)
    except OSError:
        client.close()
        return
    threading.Thread(
        target=forward, args=(client, upstream, 0), daemon=True
    ).start()
    forward(upstream, client, RESPONSE_DELAY_SECONDS)
    upstream.close()
    client.close()


def main():
    with open(PID_FILE, "w") as pid_file:
        pid_file.write(str(os.getpid()))

    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(LISTEN_ADDRESS)
    server.listen()
    while True:
        client, _ = server.accept()
        threading.Thread(target=handle_connection, args=(client,), daemon=True).start()


if __name__ == "__main__":
    main()
