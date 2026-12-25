#!/usr/bin/env python3
"""Write the MCAP files of this directory with the reference Python writer.

Usage: pip install mcap zstandard lz4 && ./generate.py <output directory>
"""

import json
import struct
import sys
import zlib
from pathlib import Path

from mcap.writer import CompressionType, IndexType, Writer

out = Path(sys.argv[1])
out.mkdir(parents=True, exist_ok=True)

START = 1767225600_000_000_000  # 2026-01-01 00:00:00 UTC in nanoseconds
IMU_SCHEMA = json.dumps({"type": "object", "properties": {"x": {"type": "number"}, "y": {"type": "number"}}}).encode()
POINT_SCHEMA = b"float64 x\nfloat64 y\nfloat64 z\n"


def write(name, messages=30, attachments=False, unused_channel=False, **options):
    with open(out / name, "wb") as f:
        writer = Writer(f, **options)
        writer.start(profile="", library="clickhouse-test")
        imu_schema = writer.register_schema("Imu", "jsonschema", IMU_SCHEMA)
        point_schema = writer.register_schema("geometry_msgs/msg/Point", "ros2msg", POINT_SCHEMA)
        imu = writer.register_channel("/imu", "json", imu_schema)
        pose = writer.register_channel("/pose", "cdr", point_schema, {"offered_qos_profiles": "- history: 1\n  depth: 10\n"})
        # A channel without a schema.
        log = writer.register_channel("/log", "json", 0, {"level": "info", "source": "test"})
        if unused_channel:
            writer.register_channel("/unused", "cdr", writer.register_schema("std_msgs/msg/Empty", "ros2msg", b""))
        if attachments:
            writer.add_metadata("robot", {"name": "r2", "site": "lab"})
            writer.add_attachment(START, START, "calibration.txt", "text/plain", b"fx=1.0\n")
        for i in range(messages):
            t = START + i * 1_000_000
            if i % 3 == 0:
                writer.add_message(imu, t, json.dumps({"x": i / 10, "y": -i}).encode(), t - 1000, i // 3)
            elif i % 3 == 1:
                # The encapsulation header of CDR in little endian, then three doubles.
                writer.add_message(pose, t, b"\x00\x01\x00\x00" + struct.pack("<3d", i, i * 0.5, -1.0), t, i // 3)
            else:
                writer.add_message(log, t, json.dumps({"msg": f"step {i}"}).encode(), t, 0)
        if attachments:
            writer.add_attachment(START + 1, START + 1, "notes.txt", "text/plain", b"done\n")
        writer.finish()


# The same messages in every kind of file.
write("uncompressed.mcap", chunk_size=256, compression=CompressionType.NONE)
write("unchunked.mcap", use_chunking=False)
write(
    "no_summary.mcap",
    chunk_size=256,
    compression=CompressionType.ZSTD,
    index_types=IndexType.NONE,
    repeat_channels=False,
    repeat_schemas=False,
    use_statistics=False,
    use_summary_offsets=False,
    enable_crcs=False,
)
write("no_summary_offsets.mcap", chunk_size=256, compression=CompressionType.ZSTD, use_summary_offsets=False)
write("attachments.mcap", chunk_size=256, compression=CompressionType.ZSTD, attachments=True, enable_data_crcs=True)
write("empty.mcap", messages=0)

# The writer of rosbag2 counts in the statistics only the schemas and the channels that have messages.
write("unused_channel.mcap", chunk_size=256, compression=CompressionType.ZSTD, unused_channel=True)
data = bytearray((out / "unused_channel.mcap").read_bytes())
summary_start = struct.unpack_from("<Q", data, len(data) - 28)[0]
record = summary_start
while data[record] != 0x0B:
    record += 9 + struct.unpack_from("<Q", data, record + 1)[0]
assert struct.unpack_from("<HI", data, record + 17) == (3, 4)
struct.pack_into("<HI", data, record + 17, 2, 3)
struct.pack_into("<I", data, len(data) - 12, zlib.crc32(data[summary_start : len(data) - 12]))
(out / "unused_channel.mcap").write_bytes(data)

# The first Summary Offset record, which has the place of the schemas, refers to the start of the file.
data = bytearray((out / "uncompressed.mcap").read_bytes())
summary_start, offsets_start = struct.unpack_from("<QQ", data, len(data) - 28)
assert data[offsets_start] == 0x0E
struct.pack_into("<Q", data, offsets_start + 10, 8)
struct.pack_into("<I", data, len(data) - 12, zlib.crc32(data[summary_start : len(data) - 12]))
(out / "bad_summary_offset.mcap").write_bytes(data)

# The same file without this record, so the schemas have no offset.
data = bytearray((out / "uncompressed.mcap").read_bytes())
del data[offsets_start : offsets_start + 26]
struct.pack_into("<I", data, len(data) - 12, zlib.crc32(data[summary_start : len(data) - 12]))
(out / "partial_summary_offsets.mcap").write_bytes(data)
