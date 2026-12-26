#!/usr/bin/env python3
"""A fake ClickHouse server that answers the query of clickhouse-client with a crafted reply.

It is used by the tests of what a reader of the native protocol does with a malformed result block:
a real server never sends one. The server announces `REVISION`, so the reply must use its layout.
"""

import os
import shlex
import socket
import struct
import subprocess
import threading

# DBMS_MIN_REVISION_WITH_REPLICATED_SERIALIZATION
REVISION = 54482
QUERY = "SELECT 'the reply of a fake server'"


def writeVarUInt(x, ba):
    while True:
        byte = x & 0x7F
        x >>= 7
        ba.append(byte | (0x80 if x else 0))
        if not x:
            return


def writeStringBinary(s, ba):
    b = bytes(s, "utf-8")
    writeVarUInt(len(b), ba)
    ba.extend(b)


def serverHello(proto_caps="notchunked", settings=()):
    ba = bytearray()
    writeVarUInt(0, ba)  # Hello
    writeStringBinary("fake server", ba)
    writeVarUInt(24, ba)  # major
    writeVarUInt(9, ba)  # minor
    writeVarUInt(REVISION, ba)
    writeVarUInt(1, ba)  # parallel replicas protocol version (>= 54471)
    writeStringBinary("UTC", ba)  # timezone (>= 54058)
    writeStringBinary("fake", ba)  # display name (>= 54372)
    writeVarUInt(0, ba)  # version patch (>= 54401)
    writeStringBinary(proto_caps, ba)  # proto_send chunked (>= 54470)
    writeStringBinary(proto_caps, ba)  # proto_recv chunked (>= 54470)
    writeVarUInt(0, ba)  # password complexity rules (>= 54461)
    ba.extend(struct.pack("<Q", 0))  # nonce (>= 54462)
    for name in settings:  # the server settings (>= 54474): name, flags, value
        writeStringBinary(name, ba)
        writeVarUInt(0, ba)
        writeStringBinary("1", ba)
    writeStringBinary("", ba)  # end of the server settings
    writeVarUInt(0, ba)  # query plan serialization version (>= 54477)
    writeVarUInt(0, ba)  # cluster function protocol version (>= 54479)
    return bytes(ba)


END_OF_STREAM = bytes([5])  # the EndOfStream packet


def serveQueries(listener, replies, proto_caps="notchunked", settings=()):
    """Answers the queries of one client in order: `replies` is a list of (a part of the text of the query, the reply)."""
    connection, _ = listener.accept()
    with connection:
        connection.settimeout(60)
        received = connection.recv(65536)  # the Hello of the client
        connection.sendall(serverHello(proto_caps, settings))
        for text, reply in replies:
            # The addendum and the Query packet follow. Once the text of the query is here, the
            # client is about to wait for the result.
            while text.encode() not in received:
                chunk = connection.recv(65536)
                if not chunk:
                    return
                received += chunk
            received = received[received.index(text.encode()) + len(text.encode()) :]
            connection.sendall(reply)
        # The reply may be cut short: signal EOF so that the client gets a short read instead of
        # waiting for the missing bytes, then wait until it closes the connection.
        connection.shutdown(socket.SHUT_WR)
        try:
            while connection.recv(65536):
                pass
        except OSError:
            pass


def serveOneQuery(listener, reply, proto_caps="notchunked", settings=()):
    """Answers the query of one client with `reply`, without parsing what the client sends."""
    serveQueries(listener, [(QUERY, reply)], proto_caps, settings)


def serveHelloException(listener, packet):
    """Answers the Hello of one client with `packet` instead of the server Hello."""
    connection, _ = listener.accept()
    with connection:
        connection.settimeout(60)
        connection.recv(65536)  # the Hello of the client
        connection.sendall(packet)
        connection.shutdown(socket.SHUT_WR)
        try:
            while connection.recv(65536):
                pass
        except OSError:
            pass


def runClientWithFakeServer(serve, query=QUERY, extra_args=(), proto_caps="notchunked"):
    """The output and the exit status of clickhouse-client whose server is `serve(listener)`."""
    client = shlex.split(os.environ["CLICKHOUSE_CLIENT_BINARY"])
    listener = socket.create_server(("127.0.0.1", 0))
    listener.settimeout(60)
    thread = threading.Thread(target=serve, args=(listener,), daemon=True)
    thread.start()
    try:
        port = listener.getsockname()[1]
        result = subprocess.run(
            client
            + ["--host", "127.0.0.1", "--port", str(port), "--compression", "0"]
            + ["--proto_caps", proto_caps]
            + list(extra_args)
            + ["--query", query],
            capture_output=True,
            timeout=120,
        )
        return (result.stdout + result.stderr).decode(
            "utf-8", "replace"
        ), result.returncode
    finally:
        thread.join(timeout=60)
        listener.close()


def runClientAgainstFakeServer(reply, proto_caps="notchunked"):
    """The output of clickhouse-client whose server answers the query with `reply`."""
    output, _ = runClientWithFakeServer(
        lambda listener: serveOneQuery(listener, reply, proto_caps),
        proto_caps=proto_caps,
    )
    return output
