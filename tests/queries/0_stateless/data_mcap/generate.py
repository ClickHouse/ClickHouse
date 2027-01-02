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


# The files for the `MCAP` format. The times of messages are in nanoseconds after `START`.


def pack_message(channel, time, data, sequence=0):
    return pack_record(0x05, struct.pack("<HIQQ", channel, sequence, START + time, START + time) + data)


class Recording:
    def __init__(self):
        self.data = bytearray(MAGIC + pack_record(0x01, pack_string(b"") + pack_string(b"clickhouse-test")))
        self.schemas = {}
        self.channels = {}
        self.chunk_indexes = []
        self.attachment_indexes = []
        self.counts = {}
        self.times = []

    def add_schema(self, name, encoding, data):
        number = len(self.schemas) + 1
        self.schemas[number] = pack_record(0x03, struct.pack("<H", number) + pack_string(name) + pack_string(encoding) + pack_string(data))
        self.data += self.schemas[number]
        return number

    def add_channel(self, topic, encoding, schema=0, metadata=b""):
        number = len(self.channels) + 1
        self.channels[number] = pack_record(
            0x04, struct.pack("<HH", number, schema) + pack_string(topic) + pack_string(encoding) + pack_string(metadata)
        )
        self.data += self.channels[number]
        return number

    def count_message(self, channel, time):
        self.counts[channel] = self.counts.get(channel, 0) + 1
        self.times.append(START + time)

    def add_message(self, channel, time, data, sequence=0):
        self.count_message(channel, time)
        self.data += pack_message(channel, time, data, sequence)

    def add_chunk(self, channel=0, time=0, data=b"", sequence=0, index_padding=b""):
        """Add a chunk with one message, or an empty chunk if there is no channel."""
        records, message_index, index_offset, chunk_time = b"", b"", b"", 0
        if channel:
            self.count_message(channel, time)
            chunk_time = START + time
            records = pack_message(channel, time, data, sequence)
            message_index = pack_record(0x07, struct.pack("<HIQQ", channel, 16, chunk_time, 0) + index_padding)
        size = struct.pack("<Q", len(records))
        chunk = pack_record(0x06, struct.pack("<QQ", chunk_time, chunk_time) + size + bytes(4) + pack_string(b"") + size + records)
        start = len(self.data)
        if channel:
            index_offset = struct.pack("<HQ", channel, start + len(chunk))
        self.chunk_indexes.append(
            pack_record(
                0x08,
                struct.pack("<QQQQ", chunk_time, chunk_time, start, len(chunk))
                + pack_string(index_offset) + struct.pack("<Q", len(message_index)) + pack_string(b"") + size + size,
            )
        )
        self.data += chunk + message_index

    def add_attachment(self, size):
        name = pack_string(b"map.bin") + pack_string(b"application/octet-stream")
        attachment = pack_record(0x09, struct.pack("<QQ", START, START) + name + struct.pack("<Q", size) + bytes(size) + bytes(4))
        self.attachment_indexes.append(
            pack_record(0x0A, struct.pack("<QQQQQ", len(self.data), len(attachment), START, START, size) + name)
        )
        self.data += attachment

    def write(self, name, times=None):
        counts = b"".join(struct.pack("<HQ", *count) for count in self.counts.items())
        start, end = times or (min(self.times), max(self.times))
        # The writer of rosbag2 counts only the channels and the schemas that have messages.
        statistics = pack_record(
            0x0B,
            struct.pack(
                "<QHIIIIQQ", len(self.times), len(self.schemas), len(self.counts), len(self.attachment_indexes), 0,
                len(self.chunk_indexes), start, end,
            )
            + pack_string(counts),
        )
        groups = [
            b"".join(group)
            for group in [self.schemas.values(), self.channels.values(), [statistics], self.chunk_indexes, self.attachment_indexes]
        ]
        write(name, self.data + pack_record(0x0F, bytes(4)), [group for group in groups if group])


def write_messages(name, channels):
    """Write a file with a topic, an encoding, a schema and its messages for each channel."""
    recording = Recording()
    time = 0
    for topic, encoding, schema, messages in channels:
        channel = recording.add_channel(topic, encoding, recording.add_schema(*schema) if schema else 0)
        for sequence, message in enumerate(messages):
            recording.add_message(channel, time, message, sequence)
            time += 1
    recording.write(name)


# The channel /unused has no messages, its schema is not in the summary section, and its record is repeated.
recording = Recording()
used = recording.add_channel(b"/used", b"json", metadata=pack_string(b"rate") + pack_string(b"30"))
unused_schema = recording.add_schema(b"std_msgs/msg/Empty", b"ros2msg", b"")
unused = recording.add_channel(b"/unused", b"cdr", unused_schema)
for time in range(3):
    recording.add_chunk(used, time, b'{"value": %d}' % time, time)
recording.data += recording.channels[unused]
del recording.schemas[unused_schema]
recording.write("messages/unused_channel")

# Messages before, between and after the chunks.
recording = Recording()
log = recording.add_channel(b"/log", b"json")
for i in range(5):
    add = recording.add_chunk if i % 2 else recording.add_message
    add(log, i, b'{"i": %d}' % i, i)
recording.write("messages/around_chunks")
del recording.chunk_indexes[0]
recording.write("messages/missing_chunk_index")

# Longer than 1 MiB, because a smaller object is downloaded as a whole.
recording = Recording()
log = recording.add_channel(b"/log", b"json")
for i in range(12):
    recording.add_chunk(log, i, b'{"i": %d}' % i, i)
    recording.add_attachment(128 * 1024)
recording.write("messages/attachments_between_chunks")

# The padding of the message index looks like one more entry. Some writers put wrong times into the statistics.
recording = Recording()
log = recording.add_channel(b"/log", b"json")
recording.add_chunk(log, 0, b'{"text": "%s"}' % (b"a" * 100), 0, index_padding=bytes(16))
recording.add_message(log, 1, b"{}", 1)
recording.write("messages/padded_message_index")
recording.write("messages/wrong_times_in_statistics", times=(0, 0))

recording = Recording()
log = recording.add_channel(b"/log", b"json")
recording.add_message(log, 0, b"{}", 0)
recording.write("messages/wrong_times_without_chunks", times=(0, 0))
recording.add_chunk()
recording.write("messages/wrong_times_and_empty_chunk", times=(0, 0))

# The header of a ROS 2 message in little endian.
CDR = b"\x00\x01\x00\x00"
PLAIN = (b"test_msgs/msg/Plain", b"ros2msg", b"int32 x\nfloat64 y\nstring s\n")
SEPARATOR = b"=" * 80 + b"\n"

write_messages(
    "messages/encodings",
    [
        (b"/little_endian", b"cdr", PLAIN, [CDR + struct.pack("<i4xdI", -2, 0.25, 3) + b"ab\0"]),
        (b"/big_endian", b"cdr", PLAIN, [bytes(4) + struct.pack(">i4xdI", -2, 0.25, 3) + b"ab\0"]),
        (b"/json_object", b"json", None, [b' {"a": {"b": [1, 2]}, "c.d": "e"}']),
        # These are not decoded.
        (b"/json_array", b"json", None, [b"[1, 2]"]),
        (b"/xcdr2", b"cdr", PLAIN, [b"\x00\x07\x00\x00" + struct.pack("<idI", -2, 0.25, 3) + b"ab\0"]),
        (b"/wstring", b"cdr", (b"test_msgs/msg/Wide", b"ros2msg", b"wstring text\n"), [CDR + bytes(8)]),
        (b"/idl", b"cdr", (b"test_msgs/msg/Idl", b"ros2idl", b"struct Idl { long x; };"), [CDR + bytes(4)]),
        (b"/ros1", b"ros1", (b"std_msgs/String", b"ros1msg", b"string data\n"), [struct.pack("<I", 2) + b"ab"]),
    ],
)
write_messages("messages/damaged_message", [(b"/damaged", b"cdr", PLAIN, [CDR + struct.pack("<i4xd", 1, 2.0)[:-3]])])


def deep_schema(depth):
    types = [b"T%d x\n" % i for i in range(1, depth)] + [b"uint8 x\n"]
    return types[0] + b"".join(SEPARATOR + b"MSG: p/T%d\n" % i + types[i] for i in range(1, depth))


# The first two schemas are valid. The elements of /empty_elements take no bytes, so their number can be any.
POINT = b"MSG: p/Point\nint32 x\n"
write_messages(
    "messages/schemas",
    [
        (b"/repeated_definition", b"cdr", (b"p/M", b"ros2msg", b"Point point\n" + (SEPARATOR + POINT) * 2), [CDR + struct.pack("<i", 5)]),
        (b"/empty_elements", b"cdr", (b"p/M", b"ros2msg", b"Nothing[] values\nint32 x\n" + SEPARATOR + b"MSG: p/Nothing\n"), [CDR + b"\xff" * 4]),
        (b"/no_definition", b"cdr", (b"p/M", b"ros2msg", b"Point point\n"), [CDR]),
        (b"/inside_of_itself", b"cdr", (b"p/M", b"ros2msg", b"M[] children\n"), [CDR]),
        (b"/repeated_field", b"cdr", (b"p/M", b"ros2msg", b"int32 x\nint8 x\n"), [CDR]),
        (b"/array_size", b"cdr", (b"p/M", b"ros2msg", b"int32[N] x\n"), [CDR]),
        (b"/too_deep", b"cdr", (b"p/M", b"ros2msg", deep_schema(1000)), [CDR]),
        (b"/too_many_fields", b"cdr", (b"p/M", b"ros2msg", b"".join(b"int8 x%d\n" % i for i in range(10_001))), [CDR + bytes(i % 128 for i in range(10_001))]),
        (b"/not_a_descriptor", b"protobuf", (b"p.M", b"protobuf", b"message M {}"), [b""]),
        (b"/no_schema", b"protobuf", None, [b""]),
    ],
)


def pack_bytes_message(image, raw, text, numbers, unused, last):
    data = b""
    for array in (image, raw, text):
        data += bytes(-len(data) % 4) + pack_string(array)
    data += numbers
    data += bytes(-len(data) % 4) + pack_string(unused)
    return CDR + data + bytes(-len(data) % 4) + struct.pack("<i", last)


schema = b"uint8[] image\nbyte[] raw\nchar[<=4] text\nuint8[3] rgb\nbyte[2] flags\nuint8[] unused\nint32 last\n"
bytes_messages = [
    pack_bytes_message(b"\x00\xff[1]", b"ab", b"xyz", bytes([1, 2, 3, 4, 5]), b"123", 7),
    pack_bytes_message(b"", b"", b"", bytes([6, 7, 8, 9, 10]), b"", 8),
]
write_messages("messages/bytes", [(b"/bytes", b"cdr", (b"p/Bytes", b"ros2msg", schema), bytes_messages)])
write_messages("messages/damaged_bytes", [(b"/damaged", b"cdr", (b"p/Image", b"ros2msg", b"uint8[] image\n"), [CDR + struct.pack("<I", 100) + b"abc"])])

# Two recordings of one topic, the second has fewer fields.
version = (b"p/State", b"ros2msg", b"int32 id\nfloat64 speed\nint32[] wheels\n")
write_messages("messages/versions/1", [(b"/state", b"cdr", version, [CDR + struct.pack("<i4xdI2i", 1, 10.0, 2, 3, 4)])])
version = (b"p/State", b"ros2msg", b"int32 id\n")
write_messages("messages/versions/2", [(b"/state", b"cdr", version, [CDR + struct.pack("<i", 2)])])

# One topic with two schemas, the second starts after a message of the first.
recording = Recording()
number = recording.add_channel(b"/mixed", b"cdr", recording.add_schema(b"p/A", b"ros2msg", b"int32 x\n"))
recording.add_chunk(number, 0, CDR + struct.pack("<i", 1))
text = recording.add_channel(b"/mixed", b"cdr", recording.add_schema(b"p/B", b"ros2msg", b"string x\n"))
recording.add_chunk(text, 1, CDR + struct.pack("<I", 4) + b"two\0")
recording.write("messages/late_schema")


# Long arrays with an infinity inside of an array of messages.
def pack_ranges(size):
    return struct.pack(f"<I{size}f", size, *([float("inf")] + [0.5] * (size - 1)) if size else [])


schema = b"Scan[] scans\nuint8[] image\n" + SEPARATOR + b"MSG: p/Scan\nfloat32[] ranges\n"
small = CDR + struct.pack("<I", 2) + pack_ranges(2) + pack_ranges(0) + struct.pack("<I", 2) + b"\x01\x02"
large = CDR + struct.pack("<I", 1) + pack_ranges(5000) + struct.pack("<I", 20_000) + bytes(20_000)
write_messages("messages/arrays", [(b"/arrays", b"cdr", (b"p/M", b"ros2msg", schema), [small, large])])

# A tuple of ClickHouse cannot have a field `null`.
schema = b"int32 null\nint32 id\nPart part\nPart[] parts\n" + SEPARATOR + b"MSG: p/Part\nint32 null\nint32 x\n"
write_messages(
    "messages/field_null",
    [
        (b"/fields", b"cdr", (b"p/M", b"ros2msg", schema), [CDR + struct.pack("<iiiiIiiii", 1, 2, 3, 4, 2, 5, 6, 7, 8)]),
        (b"/only_null", b"cdr", (b"p/M", b"ros2msg", b"int32 null\n"), [CDR + struct.pack("<i", 9)]),
    ],
)


def pack_varint(value):
    value &= (1 << 64) - 1
    res = bytearray()
    while value >= 0x80:
        res.append(value & 0x7F | 0x80)
        value >>= 7
    return bytes(res) + bytes([value])


def pack_protobuf(*fields):
    """Each field is its number and its value. Bytes are a string or a nested message."""
    res = b""
    for number, value in fields:
        if isinstance(value, int):
            res += pack_varint(number << 3) + pack_varint(value)
        elif isinstance(value, float):
            res += pack_varint(number << 3 | 1) + struct.pack("<d", value)
        else:
            res += pack_varint(number << 3 | 2) + pack_varint(len(value)) + value
    return res


# A Protobuf schema is also a Protobuf message, see `google/protobuf/descriptor.proto`.
DOUBLE, INT64, INT32, STRING, GROUP, MESSAGE, BYTES, ENUM = 1, 3, 5, 9, 10, 11, 12, 14
OPTIONAL, REPEATED = 1, 3


def describe_field(name, number, kind, type_name=b"", label=OPTIONAL, options=()):
    return pack_protobuf((1, name), (3, number), (4, label), (5, kind), *([(6, type_name)] if type_name else []), *options)


def describe_message(name, fields, nested=(), options=()):
    return pack_protobuf((1, name), *((2, field) for field in fields), *((3, message) for message in nested), *options)


def describe_map(name, key, value, type_name=b""):
    fields = [describe_field(b"key", 1, key), describe_field(b"value", 2, value, type_name)]
    return describe_message(name, fields, options=[(7, pack_protobuf((7, 1)))])


def describe_file(name, package, messages, syntax=b"proto3", options=()):
    return pack_protobuf((1, name), (2, package), *((4, message) for message in messages), (12, syntax), *options)


timestamp = describe_message(b"Timestamp", [describe_field(b"seconds", 1, INT64), describe_field(b"nanos", 2, INT32)])
level = pack_protobuf((1, b"Level"), (2, pack_protobuf((1, b"LOW"), (2, 0))), (2, pack_protobuf((1, b"HIGH"), (2, 1))))
state = describe_message(
    b"State",
    [
        describe_field(b"stamp", 1, MESSAGE, b".google.protobuf.Timestamp"),
        describe_field(b"times", 2, MESSAGE, b".google.protobuf.Timestamp", REPEATED),
        describe_field(b"id", 3, INT32),
        describe_field(b"note", 4, STRING, options=[(9, 0), (17, 1)]),
        describe_field(b"level", 5, ENUM, b".p.Level"),
        describe_field(b"pose", 6, MESSAGE, b".p.Pose"),
        describe_field(b"poses", 7, MESSAGE, b".p.Pose", REPEATED),
        describe_field(b"named", 8, MESSAGE, b".p.State.NamedEntry", REPEATED),
        describe_field(b"numbers", 9, MESSAGE, b".p.State.NumbersEntry", REPEATED),
        describe_field(b"node", 10, MESSAGE, b".p.Node"),
        describe_field(b"raw", 11, BYTES),
    ],
    nested=[describe_map(b"NamedEntry", STRING, MESSAGE, b".p.Pose"), describe_map(b"NumbersEntry", INT32, INT32)],
    options=[(8, pack_protobuf((1, b"_note")))],
)
pose = describe_message(b"Pose", [describe_field(b"x", 1, DOUBLE), describe_field(b"level", 2, ENUM, b".p.Level")])
node = describe_message(b"Node", [describe_field(b"name", 1, STRING), describe_field(b"child", 2, MESSAGE, b".p.Node")])
state_schema = pack_protobuf(
    (1, describe_file(b"google/protobuf/timestamp.proto", b"google.protobuf", [timestamp])),
    (1, describe_file(b"state.proto", b"p", [state, pose, node], options=[(3, b"google/protobuf/timestamp.proto"), (5, level)])),
)
full = pack_protobuf(
    (1, pack_protobuf((1, START // 10**9), (2, 5))),
    (2, pack_protobuf((1, 1))),
    (2, pack_protobuf((2, 7))),
    (3, 1),
    (4, b""),
    (5, 1),
    (6, pack_protobuf((2, 1))),
    (7, pack_protobuf((1, 0.5))),
    (7, pack_protobuf((1, 1.5), (2, 1))),
    # The last entry of a key wins.
    (8, pack_protobuf((1, b"a"), (2, pack_protobuf((1, 9.5), (2, 1))))),
    (8, pack_protobuf((1, b"a"), (2, pack_protobuf((1, 2.5))))),
    (8, pack_protobuf((1, b"c.d"), (2, b""))),
    (9, pack_protobuf((1, 7), (2, 1))),
    (9, pack_protobuf((1, 8), (2, 5))),
    (9, pack_protobuf((1, 7), (2, 2))),
    (10, pack_protobuf((1, b"root"), (2, pack_protobuf((1, b"leaf"))))),
    (11, b"\x00\xff"),
)
# The enum has no value 9.
unknown = pack_protobuf((3, 3), (5, 9))

# A group is between two tags, here with the number 1.
part = describe_message(b"Part", [describe_field(b"x", 1, INT32)])
grouped = describe_message(b"M", [describe_field(b"part", 1, GROUP, b".p.M.Part"), describe_field(b"id", 2, INT32)], nested=[part])
group_schema = pack_protobuf((1, describe_file(b"group.proto", b"p", [grouped], b"proto2")))
group = pack_varint(1 << 3 | 3) + pack_protobuf((1, 99)) + pack_varint(1 << 3 | 4) + pack_protobuf((2, 5))

required = describe_message(b"M", [describe_field(b"id", 1, INT32, label=2), describe_field(b"name", 2, STRING)])
required_schema = pack_protobuf((1, describe_file(b"required.proto", b"p", [required], b"proto2")))

# Each message type is in a map of the previous one.
chain = [
    describe_message(
        b"T%d" % i,
        [describe_field(b"next", 1, MESSAGE, b".p.T%d.NextEntry" % i, REPEATED)],
        nested=[describe_map(b"NextEntry", STRING, MESSAGE, b".p.T%d" % (i + 1))],
    )
    for i in range(600)
]
deep_schema = pack_protobuf((1, describe_file(b"deep.proto", b"p", [*chain, describe_message(b"T600", [])])))

write_messages(
    "messages/protobuf",
    [
        (b"/state", b"protobuf", (b"p.State", b"protobuf", state_schema), [full, pack_protobuf((3, 2)), unknown]),
        (b"/group", b"protobuf", (b"p.M", b"protobuf", group_schema), [group]),
        (b"/required", b"protobuf", (b"p.M", b"protobuf", required_schema), [pack_protobuf((2, b"x"))]),
        (b"/too_deep", b"protobuf", (b"p.T0", b"protobuf", deep_schema), [b""]),
    ],
)

part = describe_message(
    b"Part",
    [describe_field(b"x", 1, INT32), describe_field(b"numbers", 2, MESSAGE, b".p.Part.NumbersEntry", REPEATED)],
    nested=[describe_map(b"NumbersEntry", STRING, INT32)],
)
keys = describe_message(
    b"Keys",
    [
        describe_field(b"numbers", 1, MESSAGE, b".p.Keys.NumbersEntry", REPEATED),
        describe_field(b"parts", 2, MESSAGE, b".p.Keys.PartsEntry", REPEATED),
        describe_field(b"list", 3, MESSAGE, b".p.Part", REPEATED),
    ],
    nested=[describe_map(b"NumbersEntry", STRING, INT32), describe_map(b"PartsEntry", STRING, MESSAGE, b".p.Part")],
)
keys_schema = pack_protobuf((1, describe_file(b"keys.proto", b"p", [part, keys])))


def pack_numbers(field, *numbers):
    return b"".join(pack_protobuf((field, pack_protobuf((1, key), (2, value)))) for key, value in numbers)


empty_keys = (
    pack_numbers(1, (b"", 1))
    + pack_protobuf((2, pack_protobuf((1, b""), (2, pack_protobuf((1, 2)) + pack_numbers(2, (b"", 3))))))
    + pack_protobuf((3, pack_numbers(2, (b"", 4))))
)
other_keys = pack_numbers(1, (b"", 1), (b".", 2), (b"a", 3), (b"b.", 4), (b"b.c", 5))
write_messages("messages/protobuf_map_keys", [(b"/keys", b"protobuf", (b"p.Keys", b"protobuf", keys_schema), [empty_keys, other_keys])])

# The same in Protobuf. `Node` inside of `Node` is not read.
part = describe_message(b"Part", [describe_field(b"null", 1, INT32), describe_field(b"x", 2, INT32)])
node = describe_message(b"Node", [describe_field(b"null", 1, INT32), describe_field(b"child", 2, MESSAGE, b".p.Node")])
fields = describe_message(
    b"Fields",
    [
        describe_field(b"null", 1, INT32),
        describe_field(b"id", 2, INT32),
        describe_field(b"part", 3, MESSAGE, b".p.Part"),
        describe_field(b"parts", 4, MESSAGE, b".p.Part", REPEATED),
        describe_field(b"named", 5, MESSAGE, b".p.Fields.NamedEntry", REPEATED),
    ],
    nested=[describe_map(b"NamedEntry", STRING, MESSAGE, b".p.Part")],
)
tree = describe_message(b"Tree", [describe_field(b"id", 1, INT32), describe_field(b"root", 2, MESSAGE, b".p.Node")])
null_schema = pack_protobuf((1, describe_file(b"null.proto", b"p", [part, node, fields, tree])))
parts = [pack_protobuf((1, i), (2, i + 1)) for i in range(3, 11, 2)]
message = pack_protobuf((1, 1), (2, 2), (3, parts[0]), (4, parts[1]), (4, parts[2]), (5, pack_protobuf((1, b"a"), (2, parts[3]))))
node = pack_protobuf((1, 3), (2, pack_protobuf((1, 4))))
write_messages(
    "messages/protobuf_field_null",
    [
        (b"/fields", b"protobuf", (b"p.Fields", b"protobuf", null_schema), [message]),
        (b"/node", b"protobuf", (b"p.Node", b"protobuf", null_schema), [node]),
        (b"/tree", b"protobuf", (b"p.Tree", b"protobuf", null_schema), [pack_protobuf((1, 2), (2, node))]),
    ],
)
