#!/usr/bin/env python3
"""TCP proxy for the reload test: hold the first connection until released, forward later ones."""

import os
import socket
import threading
import time

LISTEN_ADDRESS = ("127.0.0.1", 2390)
UPSTREAM_ADDRESS = ("openldap", 1389)
PID_FILE = "/tmp/hold_ldap_proxy.pid"
READY_FILE = "/tmp/hold_ldap_proxy.ready"
CONNECTED_FILE = "/tmp/hold_ldap_proxy.connected"
RELEASE_FILE = "/tmp/hold_ldap_proxy.release"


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


def handle_connection(client, hold):
    if hold:
        with open(CONNECTED_FILE, "w") as connected_file:
            connected_file.write("1")
        while not os.path.exists(RELEASE_FILE):
            time.sleep(0.05)
        client.close()
        return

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
    for path in (READY_FILE, CONNECTED_FILE, RELEASE_FILE):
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

    hold = True
    while True:
        client, _ = server.accept()
        threading.Thread(
            target=handle_connection, args=(client, hold), daemon=True
        ).start()
        hold = False


if __name__ == "__main__":
    main()
