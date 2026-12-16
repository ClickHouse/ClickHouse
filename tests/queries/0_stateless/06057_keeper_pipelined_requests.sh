#!/usr/bin/env bash
# Tags: zookeeper

CUR_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
# shellcheck source=../shell_config.sh
. "$CUR_DIR"/../shell_config.sh

# Requests written with one socket write, on legacy connections and on connections that sent
# `EnablePipelinedRequests`: every request must be answered, in order.

python3 - <<'EOF'
import os
import shlex
import socket
import struct
import subprocess
import time

compressor = shlex.split(os.environ["CLICKHOUSE_COMPRESSOR"])

OP_EXISTS = 3
OP_ENABLE_PIPELINED_REQUESTS = 509

# `uuid\nspan_id\ntracestate\ntrace_flags\n`, see `TracingContext::serialize`
TRACING_CONTEXT = b"8f2a6c1e-4b7d-4e2a-9c3f-1d5e7a9b0c2d\n42\nkey=value\n0\n"


def compress(data, block_size=None):
    args = list(compressor)
    if block_size is not None:
        args += ["--block-size", str(block_size)]
    return subprocess.run(args, input=data, stdout=subprocess.PIPE, check=True).stdout


def decompress(data):
    return subprocess.run(compressor + ["--decompress"], input=data, stdout=subprocess.PIPE, check=True).stdout


def recv_exact(s, n):
    data = b""
    while len(data) < n:
        chunk = s.recv(n - len(data))
        if not chunk:
            return None
        data += chunk
    return data


class Session:
    def __init__(self, protocol_version=0):
        self.compressed = protocol_version == 10
        self.tracing = protocol_version == 12
        self.next_xid = 1
        self.decoded = b""
        self.s = socket.create_connection((os.environ["CLICKHOUSE_HOST"], int(os.environ["CLICKHOUSE_PORT_KEEPER"])), timeout=120)
        self.s.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
        # handshake length 45, protocol version, [use_xid_64, use_compression], last zxid, timeout ms, session id, password, read only
        handshake = struct.pack("!ii", 45, protocol_version)
        if self.tracing:
            handshake += b"\x00\x00"
        handshake += struct.pack("!qiqi", 0, 30000, 0, 16) + b"\x00" * 17
        self.s.sendall(handshake)
        recv_exact(self.s, 40)

    def request(self, op_num, body, tracing_context=None):
        xid = self.next_xid
        self.next_xid += 1
        payload = struct.pack("!ii", xid, op_num) + body
        data = struct.pack("!i", len(payload)) + payload
        if self.tracing:
            data += b"\x01" + tracing_context if tracing_context is not None else b"\x00"
        return xid, data

    def exists(self, tracing_context=None):
        # path "/", no watch
        return self.request(OP_EXISTS, struct.pack("!i", 1) + b"/" + b"\x00", tracing_context)

    def enable_pipelined_requests(self):
        return self.request(OP_ENABLE_PIPELINED_REQUESTS, b"")

    def send(self, data):
        self.s.sendall(compress(data) if self.compressed else data)

    def receive(self):
        """Returns (xid, error) of the next response, or None if the connection is closed."""
        if not self.compressed:
            header = recv_exact(self.s, 4)
            if header is None:
                return None
            response = recv_exact(self.s, struct.unpack("!i", header)[0])
            if response is None:
                return None
            return struct.unpack("!iqi", response[:16])[0::2]
        while len(self.decoded) < 4 or len(self.decoded) < 4 + struct.unpack("!i", self.decoded[:4])[0]:
            # checksum (16 bytes), method (1 byte), compressed size including the 9-byte header, decompressed size
            header = recv_exact(self.s, 25)
            if header is None:
                return None
            block = recv_exact(self.s, struct.unpack("<I", header[17:21])[0] - 9)
            if block is None:
                return None
            self.decoded += decompress(header + block)
        length = struct.unpack("!i", self.decoded[:4])[0]
        response = self.decoded[4:4 + length]
        self.decoded = self.decoded[4 + length:]
        return struct.unpack("!iqi", response[:16])[0::2]

    def check(self, name, xids):
        received = []
        errors = []
        while len(received) < len(xids):
            response = self.receive()
            if response is None:
                break
            received.append(response[0])
            errors.append(response[1])
        if received == xids and all(error == 0 for error in errors):
            print(f"{name}: {len(xids)} responses in order")
        else:
            print(f"{name}: expected xids {xids}, received {received} with errors {errors}")

    def opt_in(self, name):
        xid, data = self.enable_pipelined_requests()
        self.send(data)
        self.check(name + ", opt-in", [xid])

    def close(self):
        self.s.close()


def batch(session, count):
    xids = []
    data = b""
    for _ in range(count):
        xid, request = session.exists()
        xids.append(xid)
        data += request
    return xids, data


# 1. A legacy connection gets several requests with one socket write.
session = Session()
xids, data = batch(session, 8)
session.send(data)
session.check("legacy", xids)
session.close()

# 2. A pipelined connection gets batches of different sizes, around the limit of requests per wake-up.
session = Session()
session.opt_in("pipelined")
for count in [1, 2, 64, 65, 200]:
    xids, data = batch(session, count)
    session.send(data)
    session.check(f"pipelined, {count} requests", xids)
session.close()

# 3. A request that arrives in two parts, then more requests.
session = Session()
session.opt_in("split")
xid, data = session.exists()
session.send(data[:7])
time.sleep(0.2)
xids, more = batch(session, 5)
session.send(data[7:] + more)
session.check("split", [xid] + xids)
session.close()

# 4. A compressed session, each request in its own compressed block, all blocks with one socket write.
session = Session(protocol_version=10)
session.opt_in("compressed")
xids, data = batch(session, 64)
session.s.sendall(compress(data, block_size=len(data) // 64))
session.check("compressed", xids)
session.close()

# 5. A session with tracing context, requests with and without a context.
session = Session(protocol_version=12)
session.opt_in("tracing")
xids = []
data = b""
for i in range(16):
    xid, request = session.exists(TRACING_CONTEXT if i % 2 else None)
    xids.append(xid)
    data += request
session.send(data)
session.check("tracing", xids)
session.close()

# 6. A pipelined connection gets a request whose length prefix is 1 larger than its body, then one padding byte, so the
# framing sees a whole request. The server must close the connection without an answer.
session = Session()
session.opt_in("length mismatch")
xid, data = session.exists()
length = struct.unpack("!i", data[:4])[0]
session.send(struct.pack("!i", length + 1) + data[4:] + b"\x00")
try:
    response = session.receive()
except ConnectionResetError:
    response = None
if response is None:
    print("length mismatch: connection closed")
else:
    print(f"length mismatch: unexpected response {response}")
session.close()
EOF
