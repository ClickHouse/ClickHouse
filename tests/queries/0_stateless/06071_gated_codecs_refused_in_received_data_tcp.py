#!/usr/bin/env python3
"""A compressed `Data` packet of the native protocol selects its decoder by its method byte. The experimental and beta
codecs (the ones gated by an `enable_<codec>_codec` setting) are refused before anything is decoded, unless
`allow_experimental_codecs_in_received_data` is enabled, for every query kind: the client declares the kind, so a
`SECONDARY_QUERY` is refused as well."""

import os
import random
import socket
import struct
import time

CLICKHOUSE_PORT = int(os.environ.get("CLICKHOUSE_PORT_TCP", 9000))
CLICKHOUSE_HOST = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
CLICKHOUSE_USER = os.environ.get("CLICKHOUSE_USER", "default")

CLIENT_HELLO = 0
CLIENT_QUERY = 1
CLIENT_DATA = 2
SERVER_HELLO = 0
SERVER_EXCEPTION = 2

# Includes `initial_query_start_time` and the interserver secret field.
CLIENT_REVISION = 54449

QUERY_KIND_INITIAL = 1
QUERY_KIND_SECONDARY = 2
INTERFACE_TCP = 1

REFUSED = "is not accepted in compressed data received from a client or another server"


def write_varuint(value):
    result = bytearray()
    while value > 0x7F:
        result.append(0x80 | (value & 0x7F))
        value >>= 7
    result.append(value & 0x7F)
    return bytes(result)


def write_string(s):
    if isinstance(s, str):
        s = s.encode("utf-8")
    return write_varuint(len(s)) + s


def recv_exact(sock, n):
    data = b""
    while len(data) < n:
        chunk = sock.recv(n - len(data))
        if not chunk:
            raise ConnectionError("Connection closed")
        data += chunk
    return data


def read_varuint(sock):
    result = 0
    shift = 0
    while True:
        byte = recv_exact(sock, 1)[0]
        result |= (byte & 0x7F) << shift
        if (byte & 0x80) == 0:
            return result
        shift += 7


def read_string(sock):
    length = read_varuint(sock)
    return recv_exact(sock, length).decode("utf-8", errors="replace") if length else ""


def read_exception(sock):
    recv_exact(sock, 4)  # code
    read_string(sock)  # name
    return read_string(sock)


def hello(sock):
    sock.sendall(
        write_varuint(CLIENT_HELLO)
        + write_string("ClickHouse test")
        + write_varuint(25)
        + write_varuint(1)
        + write_varuint(CLIENT_REVISION)
        + write_string("")  # database
        + write_string(CLICKHOUSE_USER)
        + write_string("")  # password
    )
    packet_type = read_varuint(sock)
    if packet_type == SERVER_EXCEPTION:
        raise Exception(read_exception(sock))
    assert packet_type == SERVER_HELLO, packet_type
    read_string(sock)  # name
    read_varuint(sock)  # major
    read_varuint(sock)  # minor
    read_varuint(sock)  # revision
    read_string(sock)  # timezone
    read_string(sock)  # display name
    read_varuint(sock)  # patch


def client_info(query_kind):
    return (
        struct.pack("<B", query_kind)
        + write_string(CLICKHOUSE_USER)  # initial_user
        + write_string("")  # initial_query_id
        + write_string("127.0.0.1:9000")  # initial_address
        + struct.pack("<Q", int(time.time() * 1e6))  # initial_query_start_time_us
        + struct.pack("<B", INTERFACE_TCP)
        + write_string("testuser")  # os_user
        + write_string("testhost")  # client_hostname
        + write_string("ClickHouse test")  # client_name
        + write_varuint(25)
        + write_varuint(1)
        + write_varuint(CLIENT_REVISION)
        + write_string("")  # quota_key
        + write_varuint(0)  # distributed_depth
        + write_varuint(1)  # version_patch
        + struct.pack("<B", 0)  # no OpenTelemetry
    )


def settings(values):
    result = b""
    for name, value in values.items():
        result += write_string(name) + write_varuint(0x1) + write_string(str(value))
    return result + write_string("")


def block_frame(method_and_payload, decompressed_size):
    """A compressed block: the checksum (wrong: the method byte is checked first), the header, the payload."""
    return (
        b"\x00" * 16
        + method_and_payload[:1]
        + struct.pack("<II", 9 + len(method_and_payload) - 1, decompressed_size)
        + method_and_payload[1:]
    )


def send_block(query_kind, frame, query_settings):
    """Sends a query with compression and then a `Data` packet with the block, returns the message of the exception."""
    sock = socket.create_connection((CLICKHOUSE_HOST, CLICKHOUSE_PORT), timeout=30)
    try:
        hello(sock)
        sock.sendall(
            write_varuint(CLIENT_QUERY)
            + write_string(f"test-{random.randint(0, 2**63)}")
            + client_info(query_kind)
            + settings(query_settings)
            + write_string("")  # interserver secret hash
            + write_varuint(2)  # stage: Complete
            + write_varuint(1)  # compression: enabled
            + write_string("SELECT 1")
        )
        # The `Data` packet of the external tables: the name of the table is not compressed, the block is.
        sock.sendall(write_varuint(CLIENT_DATA) + write_string("") + frame)
        # The block is read before the query runs, so the first packet of the answer is the exception.
        packet_type = read_varuint(sock)
        if packet_type != SERVER_EXCEPTION:
            return f"packet {packet_type}"
        return read_exception(sock)
    finally:
        sock.close()


PAYLOAD = b"payloadpayloadxx"
# The codecs implemented in the repository, so they are known in every build. The checksum is verified before a codec
# nested in `Multiple` and the variant of `T64` are known, so those are covered by the HTTP test, where it is disabled.
FRAMES = {
    "MinLZ": block_frame(b"\xa3" + PAYLOAD, 16),
    "Wallaby": block_frame(b"\xa2" + PAYLOAD, 16),
}


def main():
    for query_kind_name, query_kind in (
        ("initial", QUERY_KIND_INITIAL),
        ("secondary", QUERY_KIND_SECONDARY),
    ):
        for frame_name, frame in FRAMES.items():
            for query_settings in (
                {},
                {"allow_experimental_codecs_in_received_data": 1},
            ):
                message = send_block(query_kind, frame, query_settings)
                result = "refused" if REFUSED in message else "not refused by the gate"
                with_setting = " with the setting" if query_settings else ""
                print(f"{query_kind_name} {frame_name}{with_setting}: {result}")

    # A generally available codec is accepted: the error is about the checksum of the block, which is wrong.
    message = send_block(QUERY_KIND_INITIAL, block_frame(b"\x82" + PAYLOAD, 16), {})
    print("LZ4:", "checksum" if "Checksum doesn't match" in message else message)


if __name__ == "__main__":
    main()
