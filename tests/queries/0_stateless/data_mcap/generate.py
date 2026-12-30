#!/usr/bin/env python3
"""Write MCAP files. The tests run this script, so it needs only the standard library.

Usage: ./generate.py <output directory>
"""

import struct
import sys
from pathlib import Path

START = 1767225600_000_000_000  # 2026-01-01 00:00:00 UTC in nanoseconds
MAGIC = b"\x89MCAP0\r\n"


def pack_record(opcode, content):
    return struct.pack("<BQ", opcode, len(content)) + content


def pack_string(value):
    return struct.pack("<I", len(value)) + value


def recording(num_chunks=3, count_channels=True, padding=b""):
    """Return the bytes before the summary section and the groups of the summary section."""

    def record(opcode, content):
        return pack_record(opcode, content + padding)

    schema = record(0x03, struct.pack("<H", 1) + pack_string(b"Log") + pack_string(b"jsonschema") + pack_string(b"{}"))
    channel = record(0x04, struct.pack("<HH", 1, 1) + pack_string(b"/log") + pack_string(b"json") + pack_string(b""))
    data = bytearray(MAGIC + record(0x01, pack_string(b"ros2") + pack_string(b"clickhouse-test")) + schema + channel)

    # Longer than the first read at the start of the file, so the metadata record after it takes one more read.
    content = bytes(10_000)
    name, media_type = pack_string(b"map.bin"), pack_string(b"application/octet-stream")
    attachment = record(0x09, struct.pack("<QQ", START, START) + name + media_type + struct.pack("<Q", len(content)) + content + bytes(4))
    attachment_index = record(0x0A, struct.pack("<QQQQQ", len(data), len(attachment), START, START, len(content)) + name + media_type)
    data += attachment

    name = pack_string(b"robot")
    metadata = record(0x0C, name + pack_string(pack_string(b"name") + pack_string(b"r2")))
    metadata_index = record(0x0D, struct.pack("<QQ", len(data), len(metadata)) + name)
    data += metadata

    chunk_index = b""
    for time in range(START, START + num_chunks):
        message = record(0x05, struct.pack("<HIQQ", 1, 0, time, time) + b"{}")
        size = struct.pack("<Q", len(message))
        chunk = record(0x06, struct.pack("<QQ", time, time) + size + bytes(4) + pack_string(b"") + size + message)
        message_index = record(0x07, struct.pack("<HIQQ", 1, 16, time, 0))
        chunk_index += record(
            0x08,
            struct.pack("<QQQQIHQQ", time, time, len(data), len(chunk), 10, 1, len(data) + len(chunk), len(message_index))
            + pack_string(b"") + size + size,
        )
        data += chunk + message_index
    data += record(0x0F, bytes(4))

    counts = struct.pack("<HQ", 1, num_chunks) if count_channels and num_chunks else b""
    end = START + num_chunks - 1 if num_chunks else 0
    statistics = record(
        0x0B, struct.pack("<QHIIIIQQ", num_chunks, 1, 1, 1, 1, num_chunks, START if num_chunks else 0, end) + pack_string(counts)
    )
    return data, [group for group in [schema, channel, statistics, chunk_index, attachment_index, metadata_index] if group]


def replace_uint64(record, position, value):
    return record[:position] + struct.pack("<Q", value) + record[position + 8 :]


def summary_offsets(data, groups):
    """Return the opcode, the start and the size of each group."""
    starts = [len(data) + sum(map(len, groups[:i])) for i in range(len(groups))]
    return [(group[0], start, len(group)) for group, start in zip(groups, starts)]


def pack_footer(summary_start, offsets_start):
    return pack_record(0x02, struct.pack("<QQI", summary_start, offsets_start, 0))


def write(name, data, groups, offsets=None, footer=None):
    if offsets is None:
        offsets = summary_offsets(data, groups)
    summary = b"".join(groups)
    if footer is None:
        footer = pack_footer(len(data) if groups else 0, len(data) + len(summary) if offsets else 0)
    offsets = b"".join(pack_record(0x0E, struct.pack("<BQQ", *offset)) for offset in offsets)
    path = Path(sys.argv[1]) / f"{name}.mcap"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(data + summary + offsets + footer + MAGIC)


data, groups = recording()
schema, channel, statistics, chunk_index, attachment_index, metadata_index = groups
offsets = summary_offsets(data, groups)
start, end = len(data), len(data) + len(b"".join(groups))

write("valid/recording", data, groups)
write("valid/no_messages", *recording(num_chunks=0))
write("valid/no_summary", data, [])
write("valid/no_summary_offsets", data, groups, offsets=[])
write("valid/no_chunk_index_offset", data, groups, [offset for offset in offsets if offset[0] != 0x08])
write("valid/no_channel_counts", *recording(count_channels=False))
write("valid/padded_records", *recording(padding=b"\xff\xff\xff"))
write("valid/private_record", data, [schema, pack_record(0x80, b"private"), channel, *groups[2:]])
# The writer of rosbag2 does not count a channel without messages. Readers must ignore a schema with the id 0.
schema_0 = pack_record(0x03, struct.pack("<H", 0) + pack_string(b"Ignored") + pack_string(b"") + pack_string(b""))
channel_2 = pack_record(0x04, struct.pack("<HH", 2, 0) + pack_string(b"/unused") + pack_string(b"cdr") + pack_string(b""))
write("valid/unused_channel", data, [schema_0 + schema, channel + channel_2, *groups[2:]])
write("valid/repeated_records", data, [schema + schema, channel + channel, *groups[2:]])
# The reference Python writer adds a Summary Offset record also for a group without records.
write("valid/empty_groups", data, groups[:4], [*offsets[:4], (0x0A, offsets[4][1], 0), (0x0D, offsets[4][1], 0)])
# The summary section is longer than the 256 KiB that the format reads first, and the file is longer than 1 MiB, because a smaller
# object is downloaded as a whole.
write("valid/long", *recording(num_chunks=6000))

# Can be read only without the `chunks` column.
write("damaged_chunk_index", data, [schema, channel, statistics, pack_record(0x08, b""), attachment_index, metadata_index])
write("chunk_outside_of_data", data, [*groups[:3], replace_uint64(chunk_index, 25, start), attachment_index, metadata_index])
write("chunk_at_start_of_file", data, [*groups[:3], replace_uint64(chunk_index, 25, 0), attachment_index, metadata_index])
write("chunk_of_zero_bytes", data, [*groups[:3], replace_uint64(chunk_index, 33, 0), attachment_index, metadata_index])

# Each of these files differs from `valid/recording.mcap` in one place.
write("malformed/start_magic", bytes(len(MAGIC)) + data[len(MAGIC) :], groups)
write("malformed/header_opcode", MAGIC + b"\x05" + data[len(MAGIC) + 1 :], groups)
write("malformed/header_size", MAGIC + struct.pack("<BQ", 0x01, 1 << 62) + data[len(MAGIC) + 9 :], groups)
write("malformed/footer_opcode", data, groups, footer=b"\x05" + pack_footer(start, end)[1:])
write("malformed/summary_start", data, groups, footer=pack_footer(1 << 62, end))
write("malformed/offsets_start", data, groups, footer=pack_footer(start, 8))
write("malformed/chunk_index_offset", data, groups, [(0x08, offsets[3][1] + 1, offsets[3][2])])
write("malformed/chunk_index_length", data, groups, [(0x08, offsets[3][1], end)])
write("malformed/chunk_index_overlap", data, groups, [*offsets[:3], (0x08, offsets[3][1], offsets[3][2] + offsets[4][2]), *offsets[4:]])
write("malformed/attachments_as_chunk_index", data, groups, [*offsets[:4], (0x08, *offsets[4][1:]), offsets[5]])
write("malformed/different_schemas", data, [schema + schema.replace(b"Log", b"Imu"), *groups[1:]])
write("malformed/different_channels", data, [schema, channel + channel.replace(b"/log", b"/imu"), *groups[2:]])
write("malformed/part_of_a_record", data, [*groups, b"\x0d"])
write("malformed/record_size", data, [struct.pack("<BQ", 0x03, 1 << 62), *groups[1:]])
write("malformed/string_size", data, [schema, pack_record(0x04, struct.pack("<HHI", 1, 1, 1000)), *groups[2:]])
write("malformed/zero_opcode", data, [schema + pack_record(0, b""), *groups[1:]])
write("malformed/attachment_offset", data, [*groups[:4], replace_uint64(attachment_index, 9, start), metadata_index])
write("malformed/attachment_length", data, [*groups[:4], replace_uint64(attachment_index, 17, (1 << 64) - 1), metadata_index])
write("malformed/attachment_at_start_of_file", data, [*groups[:4], replace_uint64(attachment_index, 9, 0), metadata_index])
write("malformed/attachment_of_zero_bytes", data, [*groups[:4], replace_uint64(attachment_index, 17, 0), metadata_index])
write("malformed/metadata_outside_of_file", data, [*groups[:-1], pack_record(0x0D, struct.pack("<QQ", 1 << 62, 9) + pack_string(b"robot"))])
write("malformed/metadata_opcode", data, [*groups[:-1], pack_record(0x0D, struct.pack("<QQ", 8, 36) + pack_string(b"robot"))])
