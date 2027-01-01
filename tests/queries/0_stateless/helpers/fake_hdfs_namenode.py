#!/usr/bin/env python3
"""A fake HDFS namenode and datanode for the tests of the HDFS client of ClickHouse.

The namenode speaks enough of Hadoop IPC with the simple authentication for reading a file: `getFileInfo` and
`getBlockLocations`. Every file has the same content, one block on the datanode, which serves it with `OP_READ_BLOCK`.
The name of the file selects the response, so that a test can make the namenode misbehave in a way that a real one never does:
- `ok.tsv`: a correct response;
- `frame_size_lies.tsv`: the response to `getFileInfo` declares a frame of 100 MiB, then the namenode sends 10 bytes
  of it and closes the connection;
- `frame_too_large.tsv`: the response to `getFileInfo` declares a frame of 2 GiB;
- `varint_too_long.tsv`: the response header has a varint of 11 bytes;
- `group_wire_type.tsv`: the response header has a field of the wire type `START_GROUP`, which is not supported.

Every call is appended to the log file, one line per call: the method and the path.

Usage: fake_hdfs_namenode.py --port-file FILE --log FILE

The namenode and the datanode listen on free ports that the kernel selects, and the ports are written to the port file,
one per line: the namenode, the datanode.
"""

import argparse
import os
import socket
import struct
import threading

CONTENT = b"hello\n"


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


def recv_frame(conn):
    (size,) = struct.unpack(">I", recv_exact(conn, 4))
    return recv_exact(conn, size)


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


def split_delimited(frame):
    parts = []
    pos = 0
    while pos < len(frame):
        length, pos = read_varint(frame, pos)
        parts.append(frame[pos : pos + length])
        pos += length
    return parts


class Server:
    def __init__(self, log):
        self.log = log
        self.log_lock = threading.Lock()
        self.namenode = self.listen()
        self.datanode = self.listen()

    @staticmethod
    def listen():
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        sock.listen(16)
        return sock

    def write_log(self, line):
        with self.log_lock:
            with open(self.log, "a") as f:
                f.write(line + "\n")

    def file_status(self):
        status = (
            field_varint(1, 2)  # fileType: IS_FILE
            + field_bytes(2, b"")  # path
            + field_varint(3, len(CONTENT))  # length
            + field_bytes(4, field_varint(1, 0o644))  # permission
            + field_bytes(5, b"hadoop")  # owner
            + field_bytes(6, b"supergroup")  # group
            + field_varint(7, 0)  # modification_time
            + field_varint(8, 0)  # access_time
            + field_varint(10, 1)  # block_replication
            + field_varint(11, 128 * 1024 * 1024)  # blocksize
            + field_varint(13, 16386)  # fileId
        )
        return field_bytes(1, status)  # GetFileInfoResponseProto.fs

    def block_locations(self):
        datanode_port = self.datanode.getsockname()[1]
        datanode_id = (
            field_bytes(1, b"127.0.0.1")  # ipAddr
            + field_bytes(2, b"localhost")  # hostName
            + field_bytes(3, b"datanode")  # datanodeUuid
            + field_varint(4, datanode_port)  # xferPort
            + field_varint(5, 0)  # infoPort
            + field_varint(6, datanode_port)  # ipcPort
        )
        block = field_bytes(1, b"BP-1") + field_varint(2, 1) + field_varint(3, 1) + field_varint(4, len(CONTENT))
        token = field_bytes(1, b"") + field_bytes(2, b"") + field_bytes(3, b"") + field_bytes(4, b"")
        located = (
            field_bytes(1, block)  # b
            + field_varint(2, 0)  # offset
            + field_bytes(3, field_bytes(1, datanode_id))  # locs
            + field_varint(4, 0)  # corrupt
            + field_bytes(5, token)  # blockToken
        )
        blocks = (
            field_varint(1, len(CONTENT))  # fileLength
            + field_bytes(2, located)  # blocks
            + field_varint(3, 0)  # underConstruction
            + field_varint(5, 1)  # isLastBlockComplete
        )
        return field_bytes(1, blocks)  # GetBlockLocationsResponseProto.locations

    def serve_namenode(self, conn):
        with conn:
            try:
                recv_exact(conn, 7)  # "hrpc", the version, the service class, the authentication protocol
                recv_frame(conn)  # the connection context
                while True:
                    parts = split_delimited(recv_frame(conn))
                    zigzag_call_id = parse_fields(parts[0])[3]  # RpcRequestHeaderProto.callId, sint32
                    call_id = (zigzag_call_id >> 1) ^ -(zigzag_call_id & 1)
                    method = parse_fields(parts[1])[1].decode()  # RequestHeaderProto.methodName
                    path = parse_fields(parts[2]).get(1, b"").decode()  # src
                    name = os.path.basename(path)
                    self.write_log(f"{method} {name}")

                    header = field_varint(1, call_id & 0xFFFFFFFF) + field_varint(2, 0)
                    if method == "getFileInfo" and name == "frame_size_lies.tsv":
                        conn.sendall(struct.pack(">I", 100 * 1024 * 1024) + delimited(header) + b"\x00" * 7)
                        return
                    if method == "getFileInfo" and name == "frame_too_large.tsv":
                        conn.sendall(struct.pack(">I", 2 * 1024 * 1024 * 1024))
                        return
                    if method == "getFileInfo" and name == "varint_too_long.tsv":
                        bad = delimited(b"\x08" + b"\xff" * 10 + b"\x01")
                        conn.sendall(struct.pack(">I", len(bad)) + bad)
                        return
                    if method == "getFileInfo" and name == "group_wire_type.tsv":
                        bad = delimited(header + b"\x1b" + b"\x1c")
                        conn.sendall(struct.pack(">I", len(bad)) + bad)
                        return

                    if method == "getFileInfo":
                        body = self.file_status()
                    elif method == "getBlockLocations":
                        body = self.block_locations()
                    else:
                        body = b""
                    response = delimited(header) + delimited(body)
                    conn.sendall(struct.pack(">I", len(response)) + response)
            except (EOFError, OSError):
                pass

    def serve_datanode(self, conn):
        with conn:
            try:
                recv_exact(conn, 3)  # the version and the opcode
                recv_varint_delimited(conn)  # OpReadBlockProto
                self.write_log("readBlock")
                # BlockOpResponseProto: SUCCESS, the checksums NULL with 512 bytes per checksum, from the offset 0.
                checksum_info = field_bytes(1, field_varint(1, 0) + field_varint(2, 512)) + field_varint(2, 0)
                conn.sendall(delimited(field_varint(1, 0) + field_bytes(4, checksum_info)))
                for offset, seqno, last, data in ((0, 0, False, CONTENT), (len(CONTENT), 1, True, b"")):
                    header = field_fixed64(1, offset) + field_fixed64(2, seqno) + field_varint(3, int(last)) + field_fixed32(4, len(data))
                    conn.sendall(struct.pack(">IH", 4 + len(data), len(header)) + header + data)
                recv_varint_delimited(conn)  # ClientReadStatusProto
            except (EOFError, OSError):
                pass

    def accept_loop(self, sock, handler):
        while True:
            conn, _ = sock.accept()
            threading.Thread(target=handler, args=(conn,), daemon=True).start()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--port-file", required=True)
    parser.add_argument("--log", required=True)
    args = parser.parse_args()

    server = Server(args.log)
    threading.Thread(target=server.accept_loop, args=(server.datanode, server.serve_datanode), daemon=True).start()
    ports = f"{server.namenode.getsockname()[1]}\n{server.datanode.getsockname()[1]}\n"
    tmp = args.port_file + ".tmp"
    with open(tmp, "w") as f:
        f.write(ports)
    os.rename(tmp, args.port_file)
    server.accept_loop(server.namenode, server.serve_namenode)


if __name__ == "__main__":
    main()
