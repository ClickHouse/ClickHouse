#!/usr/bin/env python3
"""A fake HDFS namenode and datanode, enough for `SELECT * FROM hdfs(...)` of one small file.

The namenode answers `getFileInfo` and `getBlockLocations` with one block on the datanode at
`--datanode-host`:`--datanode-port`, which serves the block with `OP_READ_BLOCK`. Every connection
to the datanode is written to `--log`, so a test can check whether the client connected to it.

With `--erasure-coded` the block is a block group of the policy `RS-3-2-1024k` with all of its
five units on that datanode, and with `--last-block-being-written` the file is being written, so
the client asks the datanode for the length of its last block. The datanode serves neither: these
are for the checks that the client does not connect to it.
"""

import argparse
import socket
import struct
import threading

DATA = b"hello\n"


def varint(value):
    out = b""
    while True:
        byte = value & 0x7F
        value >>= 7
        if value:
            out += bytes([byte | 0x80])
        else:
            return out + bytes([byte])


def read_varint(buf, pos):
    shift = 0
    result = 0
    while True:
        byte = buf[pos]
        pos += 1
        result |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return result, pos
        shift += 7


def field_varint(number, value):
    return varint(number << 3) + varint(value)


def field_bytes(number, value):
    return varint((number << 3) | 2) + varint(len(value)) + value


def field_fixed64(number, value):
    return varint((number << 3) | 1) + struct.pack("<Q", value)


def field_fixed32(number, value):
    return varint((number << 3) | 5) + struct.pack("<I", value)


def delimited(message):
    return varint(len(message)) + message


def parse_fields(buf):
    pos = 0
    fields = {}
    while pos < len(buf):
        key, pos = read_varint(buf, pos)
        number, wire_type = key >> 3, key & 7
        if wire_type == 0:
            value, pos = read_varint(buf, pos)
        elif wire_type == 2:
            length, pos = read_varint(buf, pos)
            value = buf[pos : pos + length]
            pos += length
        else:
            raise ValueError(f"unexpected wire type {wire_type}")
        fields[number] = value
    return fields


def recv_exact(conn, size):
    data = b""
    while len(data) < size:
        chunk = conn.recv(size - len(data))
        if not chunk:
            raise EOFError
        data += chunk
    return data


def recv_varint_delimited(conn):
    value = 0
    shift = 0
    while True:
        byte = recv_exact(conn, 1)[0]
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            break
        shift += 7
    return recv_exact(conn, value)


def recv_frame(conn):
    (size,) = struct.unpack(">I", recv_exact(conn, 4))
    return recv_exact(conn, size)


def split_delimited(frame):
    parts = []
    pos = 0
    while pos < len(frame):
        length, pos = read_varint(frame, pos)
        parts.append(frame[pos : pos + length])
        pos += length
    return parts


def serve_namenode(conn, args):
    with conn:
        recv_exact(
            conn, 7
        )  # "hrpc", the version, the service class, the authentication protocol
        recv_frame(conn)  # the connection context
        while True:
            try:
                parts = split_delimited(recv_frame(conn))
            except EOFError:
                return
            zigzag_call_id = parse_fields(parts[0])[
                3
            ]  # RpcRequestHeaderProto.callId, sint32
            call_id = (zigzag_call_id >> 1) ^ -(zigzag_call_id & 1)
            method = parse_fields(parts[1])[1].decode()
            if method == "getFileInfo":
                status = (
                    field_varint(1, 2)  # fileType: IS_FILE
                    + field_bytes(2, b"")
                    + field_varint(3, len(DATA))
                    + field_bytes(4, field_varint(1, 0o644))
                    + field_bytes(5, b"owner")
                    + field_bytes(6, b"group")
                    + field_varint(7, 0)
                    + field_varint(8, 0)
                    + field_varint(10, 1)
                    + field_varint(11, 128 * 1024 * 1024)
                    + field_varint(13, 1)
                )
                body = field_bytes(1, status)
            elif method == "getBlockLocations":
                datanode_id = (
                    field_bytes(1, args.datanode_host.encode())
                    + field_bytes(2, args.datanode_host.encode())
                    + field_bytes(3, b"datanode-uuid")
                    + field_varint(4, args.datanode_port)
                    + field_varint(5, 0)
                    + field_varint(6, args.datanode_port)
                )
                block = (
                    field_bytes(1, b"BP-1")
                    + field_varint(2, 1)
                    + field_varint(3, 1)
                    + field_varint(4, len(DATA))
                )
                token = (
                    field_bytes(1, b"")
                    + field_bytes(2, b"")
                    + field_bytes(3, b"")
                    + field_bytes(4, b"")
                )
                units = 5 if args.erasure_coded else 1
                located = (
                    field_bytes(1, block)
                    + field_varint(2, 0)
                    + field_bytes(3, field_bytes(1, datanode_id)) * units
                    + field_varint(4, 0)
                    + field_bytes(5, token)
                )
                if args.erasure_coded:
                    located += field_bytes(9, bytes(range(units)))  # blockIndices
                blocks = field_varint(1, len(DATA)) + field_bytes(2, located)
                if args.last_block_being_written:
                    # underConstruction, lastBlock, isLastBlockComplete
                    blocks += (
                        field_varint(3, 1)
                        + field_bytes(4, located)
                        + field_varint(5, 0)
                    )
                else:
                    blocks += field_varint(3, 0) + field_varint(5, 1)
                if args.erasure_coded:
                    # ecPolicy: only the id of a system policy, RS-3-2-1024k
                    blocks += field_bytes(7, field_varint(4, 2))
                body = field_bytes(1, blocks)
            else:
                body = b""
            header = field_varint(1, call_id & 0xFFFFFFFF) + field_varint(2, 0)
            response = delimited(header) + delimited(body)
            conn.sendall(struct.pack(">I", len(response)) + response)


def packet(offset, seqno, last, data):
    header = (
        field_fixed64(1, offset)
        + field_fixed64(2, seqno)
        + field_varint(3, int(last))
        + field_fixed32(4, len(data))
    )
    return struct.pack(">IH", 4 + len(data), len(header)) + header + data


def serve_datanode(conn, log, lock):
    with conn:
        with lock:
            with open(log, "a") as f:
                f.write("datanode connection\n")
        try:
            recv_exact(conn, 3)  # the version and the opcode
            recv_varint_delimited(conn)  # OpReadBlockProto
            checksum_info = field_bytes(
                1, field_varint(1, 0) + field_varint(2, 512)
            ) + field_varint(2, 0)
            conn.sendall(delimited(field_varint(1, 0) + field_bytes(4, checksum_info)))
            conn.sendall(packet(0, 0, False, DATA) + packet(len(DATA), 1, True, b""))
            recv_varint_delimited(conn)  # ClientReadStatusProto
        except (EOFError, OSError):
            pass


def listen(host, port):
    sock = socket.socket()
    sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    sock.bind((host, port))
    sock.listen(16)
    return sock


def accept_loop(sock, handler):
    while True:
        conn, _ = sock.accept()
        threading.Thread(target=handler, args=(conn,), daemon=True).start()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--namenode-port", type=int, required=True)
    parser.add_argument("--datanode-host", default="127.0.0.1")
    parser.add_argument("--datanode-port", type=int, required=True)
    parser.add_argument("--erasure-coded", action="store_true")
    parser.add_argument("--last-block-being-written", action="store_true")
    parser.add_argument("--log", required=True)
    parser.add_argument("--ready-file", required=True)
    args = parser.parse_args()

    lock = threading.Lock()
    namenode = listen("127.0.0.1", args.namenode_port)
    datanode = listen(args.datanode_host, args.datanode_port)
    threading.Thread(
        target=accept_loop,
        args=(datanode, lambda c: serve_datanode(c, args.log, lock)),
        daemon=True,
    ).start()
    with open(args.ready_file, "w") as f:
        f.write("ready\n")
    accept_loop(namenode, lambda c: serve_namenode(c, args))


if __name__ == "__main__":
    main()
