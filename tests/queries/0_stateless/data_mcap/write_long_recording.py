#!/usr/bin/env python3
"""Write an MCAP file whose summary section is longer than the 256 KiB that the format reads first.

The tests run this script, so it needs only the standard library.

Usage: ./write_long_recording.py > <output file>
"""

import struct
import sys

START = 1767225600_000_000_000  # 2026-01-01 00:00:00 UTC in nanoseconds
NUM_CHUNKS = 5000
MAGIC = b"\x89MCAP0\r\n"


def pack_record(opcode, content):
    return struct.pack("<BQ", opcode, len(content)) + content


def pack_string(value):
    return struct.pack("<I", len(value)) + value


channel = pack_record(0x04, struct.pack("<HH", 1, 0) + pack_string(b"/log") + pack_string(b"json") + pack_string(b""))
data = bytearray(MAGIC + pack_record(0x01, pack_string(b"ros2") + pack_string(b"clickhouse-test")) + channel)

# The attachment is longer than the first read at the start of the file, so the metadata record after it takes one more read.
name, media_type = pack_string(b"map.bin"), pack_string(b"application/octet-stream")
size = 100_000
attachment = pack_record(0x09, struct.pack("<QQ", START, START) + name + media_type + struct.pack("<Q", size) + bytes(size + 4))
attachment_index = pack_record(0x0A, struct.pack("<QQQQQ", len(data), len(attachment), START, START, size) + name + media_type)
data += attachment

name = pack_string(b"robot")
metadata = pack_record(0x0C, name + pack_string(pack_string(b"name") + pack_string(b"r2")))
metadata_index = pack_record(0x0D, struct.pack("<QQ", len(data), len(metadata)) + name)
data += metadata

# One message in each chunk.
chunk_indexes = bytearray()
for i in range(NUM_CHUNKS):
    t = START + i * 1_000_000
    message = pack_record(0x05, struct.pack("<HIQQ", 1, i, t, t) + b"{}")
    chunk = pack_record(0x06, struct.pack("<QQQI", t, t, len(message), 0) + pack_string(b"") + struct.pack("<Q", len(message)) + message)
    message_index = pack_record(0x07, struct.pack("<HIQQ", 1, 16, t, 0))
    chunk_indexes += pack_record(
        0x08,
        struct.pack("<QQQQIHQQ", t, t, len(data), len(chunk), 10, 1, len(data) + len(chunk), len(message_index))
        + pack_string(b"") + struct.pack("<QQ", len(message), len(message)),
    )
    data += chunk + message_index
data += pack_record(0x0F, bytes(4))

last = START + (NUM_CHUNKS - 1) * 1_000_000
statistics = pack_record(0x0B, struct.pack("<QHIIIIQQIHQ", NUM_CHUNKS, 0, 1, 1, 1, NUM_CHUNKS, START, last, 10, 1, NUM_CHUNKS))

# The groups of the summary section, their offsets and the Footer record.
summary_start = len(data)
offsets = b""
for group in [channel, statistics, chunk_indexes, attachment_index, metadata_index]:
    offsets += pack_record(0x0E, struct.pack("<BQQ", group[0], len(data), len(group)))
    data += group
footer = pack_record(0x02, struct.pack("<QQI", summary_start, len(data), 0))

sys.stdout.buffer.write(data + offsets + footer + MAGIC)
