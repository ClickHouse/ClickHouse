#!/usr/bin/env python3
"""Write the MCAP files of this directory with the reference Python writer.

Usage: pip install mcap zstandard lz4 mcap-ros2-support mcap-protobuf-support && ./generate.py <output directory>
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


def write(name, messages=30, large_messages=0, attachments=False, unused_channel=False, **options):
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
        for i in range(large_messages):
            t = START + (messages + i) * 1_000_000
            writer.add_message(log, t, bytes([65 + i % 26]) * 65536, t, i)
        if attachments:
            writer.add_attachment(START + 1, START + 1, "notes.txt", "text/plain", b"done\n")
        writer.finish()


# The same messages in every kind of file.
write("zstd.mcap", chunk_size=256, compression=CompressionType.ZSTD)
write("lz4.mcap", chunk_size=256, compression=CompressionType.LZ4)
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
write("large_messages.mcap", messages=0, large_messages=20, chunk_size=1 << 20, compression=CompressionType.ZSTD)
# 80 chunks of 1 MiB, which several threads read. The file itself is small, because the messages compress well.
write("many_chunks.mcap", messages=0, large_messages=1280, chunk_size=1 << 20, compression=CompressionType.ZSTD)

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

# The same file without the schema of the channel that has no messages in the summary section, and without the Summary Offset records.
data = (out / "unused_channel.mcap").read_bytes()
summary_start = struct.unpack_from("<Q", data, len(data) - 28)[0]
records = []
record = summary_start
while record < len(data) - 37:
    opcode, size = struct.unpack_from("<BQ", data, record)
    is_unused_schema = opcode == 0x03 and struct.unpack_from("<H", data, record + 9)[0] == 3
    if not is_unused_schema and opcode != 0x0E:
        records.append(data[record : record + 9 + size])
    record += 9 + size
footer = struct.pack("<BQQQI", 0x02, 20, summary_start, 0, 0)
(out / "unused_schema.mcap").write_bytes(data[:summary_start] + b"".join(records) + footer + data[-8:])

# The same file with the Channel record of the channel that has no messages once more, outside of chunks at the end of the
# data section. The schema of the channel is only in the first chunk.
data = (out / "unused_schema.mcap").read_bytes()
summary_start = struct.unpack_from("<Q", data, len(data) - 28)[0]
record = summary_start
while not (data[record] == 0x04 and struct.unpack_from("<H", data, record + 9)[0] == 4):
    record += 9 + struct.unpack_from("<Q", data, record + 1)[0]
channel = data[record : record + 9 + struct.unpack_from("<Q", data, record + 1)[0]]
# The Data End record is 13 bytes before the summary section. Its checksum of the data section becomes zero, which means none.
data_end = struct.pack("<BQI", 0x0F, 4, 0)
footer = struct.pack("<BQQQI", 0x02, 20, summary_start + len(channel), 0, 0)
(out / "repeated_channel.mcap").write_bytes(data[: summary_start - 13] + channel + data_end + data[summary_start:-37] + footer + data[-8:])


def pack_record(opcode, content):
    return struct.pack("<BQ", opcode, len(content)) + content


def pack_string(value):
    return struct.pack("<I", len(value)) + value


# A message in a chunk and a message outside of it. The message index of the chunk has 16 more bytes at its end, which is the size of one entry.
def pack_message(i):
    return pack_record(0x05, struct.pack("<HIQQ", 1, i, START + i, START + i) + json.dumps({"i": i, "text": "a" * 100}).encode())


channel = pack_record(0x04, struct.pack("<HH", 1, 0) + pack_string(b"/log") + pack_string(b"json") + pack_string(b""))
start = b"\x89MCAP0\r\n" + pack_record(0x01, pack_string(b"") + pack_string(b"clickhouse-test"))
records = channel + pack_message(0)
chunk = pack_record(0x06, struct.pack("<QQQI", START, START, len(records), 0) + pack_string(b"") + struct.pack("<Q", len(records)) + records)
message_index = pack_record(0x07, struct.pack("<HIQQ", 1, 16, START, len(channel)) + bytes(16))
data = start + chunk + message_index + pack_message(1) + pack_record(0x0F, bytes(4))
chunk_index = pack_record(
    0x08,
    struct.pack("<QQQQIHQQ", START, START, len(start), len(chunk), 10, 1, len(start) + len(chunk), len(message_index))
    + pack_string(b"") + struct.pack("<QQ", len(records), len(records)),
)


def write_packed(name, data, chunk_indexes, start_time, end_time, messages=2):
    statistics = pack_record(0x0B, struct.pack("<QHIIIIQQIHQ", messages, 0, 1, 0, 0, len(chunk_indexes), start_time, end_time, 10, 1, messages))
    footer = pack_record(0x02, struct.pack("<QQI", len(data), 0, 0))
    (out / name).write_bytes(data + channel + b"".join(chunk_indexes) + statistics + footer + b"\x89MCAP0\r\n")


write_packed("padded_message_index.mcap", data, [chunk_index], START, START + 1)
# Some writers write wrong times into the statistics. The second file has no chunks, and the third one has a chunk without messages.
write_packed("wrong_statistics.mcap", data, [chunk_index], 0, 0)
data = start + records + pack_message(1)
write_packed("wrong_statistics_unchunked.mcap", data + pack_record(0x0F, bytes(4)), [], 0, 0)
empty_chunk = pack_record(0x06, struct.pack("<QQQI", 0, 0, 0, 0) + pack_string(b"") + struct.pack("<Q", 0))
chunk_index = pack_record(0x08, struct.pack("<QQQQIQ", 0, 0, len(data), len(empty_chunk), 0, 0) + pack_string(b"") + struct.pack("<QQ", 0, 0))
write_packed("wrong_statistics_empty_chunk.mcap", data + empty_chunk + pack_record(0x0F, bytes(4)), [chunk_index], 0, 0)

# Five messages, one per millisecond. The second and the fourth are in chunks, the others are before, between and after the chunks.
data = start + channel
chunk_indexes = []
for i in range(0, 5_000_000, 1_000_000):
    message = pack_message(i)
    if i % 2_000_000 == 0:
        data += message
        continue
    t = START + i
    chunk = pack_record(0x06, struct.pack("<QQQI", t, t, len(message), 0) + pack_string(b"") + struct.pack("<Q", len(message)) + message)
    message_index = pack_record(0x07, struct.pack("<HIQQ", 1, 16, t, 0))
    chunk_indexes.append(
        pack_record(
            0x08,
            struct.pack("<QQQQIHQQ", t, t, len(data), len(chunk), 10, 1, len(data) + len(chunk), len(message_index))
            + pack_string(b"") + struct.pack("<QQ", len(message), len(message)),
        )
    )
    data += chunk + message_index
data += pack_record(0x0F, bytes(4))
write_packed("messages_around_chunks.mcap", data, chunk_indexes, START, START + 4_000_000, messages=5)
write_packed("missing_chunk_index.mcap", data, chunk_indexes[1:], START, START + 4_000_000, messages=5)

# One byte of a message is changed, so the checksum of its chunk does not match.
data = (out / "uncompressed.mcap").read_bytes()
assert data.count(b"step 2\"") == 1
(out / "bad_crc.mcap").write_bytes(data.replace(b"step 2\"", b"step 7\""))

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


# The files for the `message` column. They need the reference encoders: pip install mcap-ros2-support mcap-protobuf-support
from google.protobuf import descriptor_pb2, descriptor_pool, message_factory, timestamp_pb2
from mcap_protobuf.writer import Writer as ProtobufWriter
from mcap_ros2.writer import Writer as ROS2Writer

SEPARATOR = "=" * 80 + "\n"
SAMPLE_SCHEMA = (
    "# A message with every kind of field.\n"
    "uint8 KIND_A=1\n"
    'string LABEL = "x # y"\n'
    "std_msgs/Header header\n"
    "bool flag\n"
    "int8 small\n"
    "uint64 big\n"
    "float32 ratio\n"
    "float64 value\n"
    "string name\n"
    "string<=8 short_name\n"
    "uint8[3] rgb\n"
    "float64[] samples\n"
    "int32[<=4] bounded\n"
    "string[] tags\n"
    "Point[] points\n"
    "geometry_msgs/Point origin\n"
    "Empty nothing\n"
    "uint8[] image\n"
    "int16 last 7\n"
    + SEPARATOR + "MSG: std_msgs/Header\nbuiltin_interfaces/Time stamp\nstring frame_id\n"
    + SEPARATOR + "MSG: builtin_interfaces/Time\nint32 sec\nuint32 nanosec\n"
    + SEPARATOR + "MSG: test_msgs/Point\nfloat32 x\nfloat32 y\n"
    + SEPARATOR + "MSG: geometry_msgs/Point\nfloat64 x\nfloat64 y\nfloat64 z\n"
    + SEPARATOR + "MSG: test_msgs/Empty\n"
)

with open(out / "ros2.mcap", "wb") as f:
    writer = ROS2Writer(f)
    sample = writer.register_msgdef("test_msgs/msg/Sample", SAMPLE_SCHEMA)
    text = writer.register_msgdef("std_msgs/msg/String", "string data\n")
    for i in range(3):
        writer.write_message(
            "/sample",
            sample,
            {
                "header": {"stamp": {"sec": 1767225600 + i, "nanosec": 5}, "frame_id": "base_link"},
                "flag": i % 2 == 0,
                "small": -i,
                "big": 2**63 + i,
                "ratio": 0.1 * i,
                "value": float("inf") if i == 2 else -1.5 * i,
                "name": ["plain", 'quote " and \\ slash', "юникод ü"][i],
                "short_name": "abc",
                "rgb": bytes([1, 2, 250 + i]),
                "samples": [float("nan"), 2.5] if i == 1 else [float(j) for j in range(i)],
                "bounded": list(range(-1, i)),
                "tags": ["a", ""][:i],
                "points": [{"x": 0.5 * j, "y": -1.0} for j in range(i)],
                "origin": {"x": 1.0, "y": 2.0, "z": 3.0 + i},
                "nothing": {},
                # The second image is over the default limit of the size of an array.
                "image": bytes(5000) if i == 1 else bytes([9] * i),
                "last": 7 - i,
            },
            log_time=START + i * 1_000_000,
            publish_time=START + i * 1_000_000,
            sequence=i,
        )
        writer.write_message("/text", text, {"data": f"line {i}"}, log_time=START + i * 1_000_000 + 1, publish_time=START, sequence=i)
    writer.finish()

# Arrays inside messages and inside arrays of messages, for the paths of the arrays that are left out.
NESTED_SCHEMA = (
    "Inner inner\n"
    "Inner[] items\n"
    "uint8[] bytes\n"
    + SEPARATOR + "MSG: test_msgs/Inner\nint32[] values\nDeep deep\n"
    + SEPARATOR + "MSG: test_msgs/Deep\nstring[] names\n"
)


def inner(values, names):
    return {"values": list(range(values)), "deep": {"names": ["n"] * names}}


with open(out / "nested_arrays.mcap", "wb") as f:
    writer = ROS2Writer(f)
    nested = writer.register_msgdef("test_msgs/msg/Nested", NESTED_SCHEMA)
    for i, message in enumerate(
        [
            {"inner": inner(1, 1), "items": [inner(2, 0)], "bytes": bytes(2)},
            {"inner": inner(5, 5), "items": [inner(1, 4), inner(4, 1), inner(4, 4)], "bytes": bytes(2)},
            {"inner": inner(0, 0), "items": [inner(0, 0)] * 4, "bytes": bytes(9)},
        ]
    ):
        writer.write_message("/nested", nested, message, log_time=START + i, publish_time=START + i, sequence=i)
    writer.finish()

# Messages that the format does not decode, and a message in big endian.
with open(out / "other_encodings.mcap", "wb") as f:
    writer = Writer(f)
    writer.start(profile="", library="clickhouse-test")
    plain = writer.register_schema("test_msgs/msg/Plain", "ros2msg", b"int32 x\nfloat64 y\nstring s\n")
    channels = [
        # The channel, the message encoding, the schema and the message.
        ("/big_endian", "cdr", plain, b"\x00\x00\x00\x00" + struct.pack(">i4xdI", -2, 0.25, 3) + b"ab\x00"),
        ("/little_endian", "cdr", plain, b"\x00\x01\x00\x00" + struct.pack("<i4xdI", -2, 0.25, 3) + b"ab\x00"),
        ("/xcdr2", "cdr", plain, b"\x00\x07\x00\x00" + struct.pack("<idI", -2, 0.25, 3) + b"ab\x00"),
        ("/wide", "cdr", writer.register_schema("test_msgs/msg/Wide", "ros2msg", b"wstring text\n"), b"\x00\x01\x00\x00" + bytes(8)),
        ("/idl", "cdr", writer.register_schema("test_msgs/msg/Idl", "ros2idl", b"module test_msgs { module msg { struct Idl { long x; }; }; };"), b"\x00\x01\x00\x00" + bytes(4)),
        ("/ros1", "ros1", writer.register_schema("std_msgs/String", "ros1msg", b"string data\n"), struct.pack("<I", 2) + b"ab"),
        ("/json_array", "json", 0, b"[1, 2]"),
        ("/json_object", "json", 0, b' {"a": {"b": [1, 2]}, "c": "d"}'),
    ]
    for i, (topic, encoding, schema, data) in enumerate(channels):
        writer.add_message(writer.register_channel(topic, encoding, schema), START + i, data, START + i, 0)
    writer.finish()

# JSON messages for the columns that are made by the schema of a topic.
STATE_SCHEMA = {
    "type": "object",
    "definitions": {"point": {"type": "object", "properties": {"x": {"type": "number"}, "y": {"type": "number"}}, "required": ["x", "y"]}},
    "properties": {
        "id": {"type": "integer"},
        "name": {"type": "string"},
        "active": {"type": "boolean"},
        "speed": {"type": ["number", "null"]},
        "position": {"$ref": "#/definitions/point"},
        "target": {"$ref": "#/definitions/point"},
        "path": {"type": "array", "items": {"$ref": "#/definitions/point"}},
        "tags": {"type": "array", "items": {"type": "string"}},
        "extra": {"type": "object"},
        "limit.max": {"type": "number"},
    },
    "required": ["id", "name", "active", "position", "path", "tags"],
}

with open(out / "typed_json.mcap", "wb") as f:
    writer = Writer(f)
    writer.start(profile="", library="clickhouse-test")
    state = writer.register_channel("/state", "json", writer.register_schema("State", "jsonschema", json.dumps(STATE_SCHEMA).encode()))
    # The other topic has a part of the fields and no schema.
    short = writer.register_channel("/short", "json", 0)
    # Two channels of one topic with different schemas.
    first = writer.register_channel("/mixed", "json", writer.register_schema("A", "jsonschema", IMU_SCHEMA))
    second = writer.register_channel("/mixed", "cdr", writer.register_schema("geometry_msgs/msg/Point", "ros2msg", POINT_SCHEMA))
    states = [
        {"id": 1, "name": "one", "active": True, "speed": 1.5, "position": {"x": 1, "y": 2.5}, "target": {"x": 3, "y": 4},
         "path": [{"x": 0, "y": 0}, {"x": 0.5, "y": -1}], "tags": ["a", "b"], "extra": {"k": [1, None]}, "limit.max": 10},
        {"id": 2, "name": "two", "active": False, "speed": None, "position": {"y": 7, "x": 6, "z": 8}, "path": [], "tags": []},
    ]
    for i, message in enumerate(states):
        writer.add_message(state, START + 10 * i, json.dumps(message).encode(), START, i)
        writer.add_message(short, START + 10 * i + 1, json.dumps({"id": 10 + i, "position": {"x": 0.25}}).encode(), START, i)
    writer.add_message(first, START + 30, b'{"x": 1, "y": 2}', START, 0)
    writer.add_message(second, START + 31, b"\x00\x01\x00\x00" + struct.pack("<3d", 3, 4, 5), START, 0)
    writer.finish()

# The message ends in the middle of a value.
with open(out / "damaged_message.mcap", "wb") as f:
    writer = Writer(f)
    writer.start(profile="", library="clickhouse-test")
    schema = writer.register_schema("test_msgs/msg/Plain", "ros2msg", b"int32 x\nfloat64 y\nstring s\n")
    writer.add_message(writer.register_channel("/damaged", "cdr", schema), START, b"\x00\x01\x00\x00" + struct.pack("<i4xd", 1, 2.0)[:-3], START, 0)
    writer.finish()


def add_field(message, name, number, kind, label=descriptor_pb2.FieldDescriptorProto.LABEL_OPTIONAL, type_name=None, **options):
    field = message.field.add(name=name, number=number, type=kind, label=label, **options)
    if type_name:
        field.type_name = type_name
    return field


F = descriptor_pb2.FieldDescriptorProto
proto = descriptor_pb2.FileDescriptorProto(name="test/sample.proto", package="test", syntax="proto3")
color = proto.enum_type.add(name="Color")
color.value.add(name="RED", number=0)
color.value.add(name="GREEN", number=1)
point = proto.message_type.add(name="Point")
add_field(point, "x", 1, F.TYPE_DOUBLE)
add_field(point, "y", 2, F.TYPE_FLOAT)
sample = proto.message_type.add(name="Sample")
add_field(sample, "frame_id", 1, F.TYPE_STRING)
add_field(sample, "count", 2, F.TYPE_INT32)
add_field(sample, "big", 3, F.TYPE_UINT64)
add_field(sample, "negative", 4, F.TYPE_SINT64)
add_field(sample, "value", 5, F.TYPE_DOUBLE)
add_field(sample, "flag", 6, F.TYPE_BOOL)
add_field(sample, "color", 7, F.TYPE_ENUM, type_name=".test.Color")
add_field(sample, "origin", 8, F.TYPE_MESSAGE, type_name=".test.Point")
add_field(sample, "points", 9, F.TYPE_MESSAGE, F.LABEL_REPEATED, ".test.Point")
add_field(sample, "numbers", 10, F.TYPE_INT32, F.LABEL_REPEATED)
add_field(sample, "data", 11, F.TYPE_BYTES)
add_field(sample, "labels", 12, F.TYPE_MESSAGE, F.LABEL_REPEATED, ".test.Sample.LabelsEntry")
add_field(sample, "note", 13, F.TYPE_STRING, proto3_optional=True, oneof_index=1)
add_field(sample, "text", 14, F.TYPE_STRING, oneof_index=0)
add_field(sample, "code", 15, F.TYPE_INT32, oneof_index=0)
sample.oneof_decl.add(name="kind")
sample.oneof_decl.add(name="_note")
entry = sample.nested_type.add(name="LabelsEntry")
entry.options.map_entry = True
add_field(entry, "key", 1, F.TYPE_STRING)
add_field(entry, "value", 2, F.TYPE_INT32)

pool = descriptor_pool.DescriptorPool()
pool.Add(proto)
Sample = message_factory.GetMessageClass(pool.FindMessageTypeByName("test.Sample"))

with open(out / "protobuf.mcap", "wb") as f:
    writer = ProtobufWriter(f)
    for i in range(3):
        message = Sample(frame_id="base_link", count=i, big=2**63 + i, negative=-i, value=float("nan") if i == 2 else 0.5 * i, flag=i == 1, color=i % 2)
        if i > 0:
            message.origin.x = 1.5
            message.origin.y = -2.0
            message.note = "set"
        for j in range(i):
            message.points.add(x=j, y=0.25)
            message.numbers.append(-j)
            message.labels[f"k{j}"] = j
        # The third value of `data` is over the default limit of the size of an array.
        message.data = [b"", b"\x00\x01\xff", bytes(5000)][i]
        if i == 1:
            message.text = "one"
        elif i == 2:
            message.code = 5
        writer.write_message("/sample", message, log_time=START + i * 1_000_000, publish_time=START + i * 1_000_000, sequence=i)
    writer.finish()

# Protobuf messages for the columns that are made by the schema of a topic: times, messages that can be absent, a type inside of itself.
proto = descriptor_pb2.FileDescriptorProto(name="test/typed.proto", package="typed", syntax="proto3", dependency=["google/protobuf/timestamp.proto"])
level = proto.enum_type.add(name="Level")
level.value.add(name="LOW", number=0)
level.value.add(name="HIGH", number=1)
pose = proto.message_type.add(name="Pose")
add_field(pose, "x", 1, F.TYPE_DOUBLE)
add_field(pose, "level", 2, F.TYPE_ENUM, type_name=".typed.Level")
node = proto.message_type.add(name="Node")
add_field(node, "name", 1, F.TYPE_STRING)
add_field(node, "child", 2, F.TYPE_MESSAGE, type_name=".typed.Node")
state = proto.message_type.add(name="State")
add_field(state, "stamp", 1, F.TYPE_MESSAGE, type_name=".google.protobuf.Timestamp")
add_field(state, "times", 2, F.TYPE_MESSAGE, F.LABEL_REPEATED, ".google.protobuf.Timestamp")
add_field(state, "id", 3, F.TYPE_INT32)
add_field(state, "note", 4, F.TYPE_STRING, proto3_optional=True, oneof_index=0)
add_field(state, "level", 5, F.TYPE_ENUM, type_name=".typed.Level")
add_field(state, "pose", 6, F.TYPE_MESSAGE, type_name=".typed.Pose")
add_field(state, "poses", 7, F.TYPE_MESSAGE, F.LABEL_REPEATED, ".typed.Pose")
add_field(state, "named", 8, F.TYPE_MESSAGE, F.LABEL_REPEATED, ".typed.State.NamedEntry")
add_field(state, "node", 9, F.TYPE_MESSAGE, type_name=".typed.Node")
add_field(state, "raw", 10, F.TYPE_BYTES)
state.oneof_decl.add(name="_note")
entry = state.nested_type.add(name="NamedEntry")
entry.options.map_entry = True
add_field(entry, "key", 1, F.TYPE_STRING)
add_field(entry, "value", 2, F.TYPE_MESSAGE, type_name=".typed.Pose")

timestamp = descriptor_pb2.FileDescriptorProto()
timestamp_pb2.DESCRIPTOR.CopyToProto(timestamp)
pool = descriptor_pool.DescriptorPool()
pool.Add(timestamp)
pool.Add(proto)
State = message_factory.GetMessageClass(pool.FindMessageTypeByName("typed.State"))
full = State(id=1, note="", level=1, raw=b"\x00\xff")
full.stamp.seconds = START // 10**9
full.stamp.nanos = 5
full.times.add(seconds=1)
full.times.add(nanos=7)
full.pose.level = 1
full.poses.add(x=0.5)
full.poses.add(x=1.5, level=1)
full.named["a"].x = 2.5
full.node.name = "root"
full.node.child.name = "leaf"
# The schema does not name this value of the enum.
unknown = State.FromString(State(id=3).SerializeToString() + b"\x28\x09")

with open(out / "typed_protobuf.mcap", "wb") as f:
    writer = Writer(f)
    writer.start(profile="", library="clickhouse-test")
    schema = writer.register_schema("typed.State", "protobuf", descriptor_pb2.FileDescriptorSet(file=[timestamp, proto]).SerializeToString())
    channel = writer.register_channel("/state", "protobuf", schema)
    for i, message in enumerate([full, State(id=2), unknown]):
        writer.add_message(channel, START + i, message.SerializeToString(deterministic=True), START + i, i)
    writer.finish()

# A chain of message types through maps. The message is empty.
proto = descriptor_pb2.FileDescriptorProto(name="test/maps.proto", package="maps", syntax="proto3")
NUM_TYPES = 600
for i in range(NUM_TYPES):
    message = proto.message_type.add(name=f"M{i}")
    if i + 1 < NUM_TYPES:
        add_field(message, "next", 1, F.TYPE_MESSAGE, F.LABEL_REPEATED, f".maps.M{i}.NextEntry")
        entry = message.nested_type.add(name="NextEntry")
        entry.options.map_entry = True
        add_field(entry, "key", 1, F.TYPE_STRING)
        add_field(entry, "value", 2, F.TYPE_MESSAGE, type_name=f".maps.M{i + 1}")

with open(out / "protobuf_maps.mcap", "wb") as f:
    # The schema is large, so it is only in the compressed chunk.
    writer = Writer(f, compression=CompressionType.ZSTD, repeat_schemas=False)
    writer.start(profile="", library="clickhouse-test")
    schema = writer.register_schema("maps.M0", "protobuf", descriptor_pb2.FileDescriptorSet(file=[proto]).SerializeToString())
    writer.add_message(writer.register_channel("/maps", "protobuf", schema), START, b"", START, 0)
    writer.finish()

# Extensions of proto2. Their file is the first in the schema, before the file with the messages that they extend.
base = descriptor_pb2.FileDescriptorProto(name="test/base.proto", package="ext", syntax="proto2")
part = base.message_type.add(name="Part")
add_field(part, "a", 1, F.TYPE_INT32)
part.extension_range.add(start=10, end=21)
extended = base.message_type.add(name="M")
add_field(extended, "name", 1, F.TYPE_STRING)
add_field(extended, "part", 2, F.TYPE_MESSAGE, type_name=".ext.Part")
extended.extension_range.add(start=100, end=536870912)

extensions = descriptor_pb2.FileDescriptorProto(name="test/extensions.proto", package="ext", syntax="proto2", dependency=["test/base.proto"])
extensions.extension.add(name="number", number=100, type=F.TYPE_INT32, label=F.LABEL_OPTIONAL, extendee=".ext.M")
extensions.extension.add(name="tags", number=101, type=F.TYPE_STRING, label=F.LABEL_REPEATED, extendee=".ext.M")
extensions.extension.add(name="detail", number=102, type=F.TYPE_MESSAGE, label=F.LABEL_OPTIONAL, extendee=".ext.M", type_name=".ext.Part")
extensions.extension.add(name="parts", number=103, type=F.TYPE_MESSAGE, label=F.LABEL_REPEATED, extendee=".ext.M", type_name=".ext.Part")
extensions.extension.add(name="ratio", number=10, type=F.TYPE_DOUBLE, label=F.LABEL_OPTIONAL, extendee=".ext.Part")

pool = descriptor_pool.DescriptorPool()
pool.Add(base)
pool.Add(extensions)
Extended = message_factory.GetMessageClassesForFiles(["test/base.proto", "test/extensions.proto"], pool)["ext.M"]


def extension(name):
    return pool.FindExtensionByName("ext." + name)


with_extensions = Extended(name="all")
with_extensions.part.a = 1
with_extensions.part.Extensions[extension("ratio")] = 0.5
with_extensions.Extensions[extension("number")] = 7
with_extensions.Extensions[extension("tags")].extend(["x", "y"])
with_extensions.Extensions[extension("detail")].a = 2
with_extensions.Extensions[extension("parts")].add(a=3)
with_extensions.Extensions[extension("parts")].add(a=4).Extensions[extension("ratio")] = 1.5
with_tags = Extended(name="tags")
with_tags.Extensions[extension("tags")].append("z")

with open(out / "protobuf_extensions.mcap", "wb") as f:
    writer = Writer(f, compression=CompressionType.ZSTD)
    writer.start(profile="", library="clickhouse-test")
    schema = writer.register_schema("ext.M", "protobuf", descriptor_pb2.FileDescriptorSet(file=[extensions, base]).SerializeToString())
    channel = writer.register_channel("/extensions", "protobuf", schema)
    for i, message in enumerate([Extended(name="none"), with_extensions, with_tags]):
        writer.add_message(channel, START + i * 1_000_000, message.SerializeToString(), START + i * 1_000_000, i)
    writer.finish()

# A chain of message types that starts at the type of an extension. The message has the extension with an empty value.
proto = descriptor_pb2.FileDescriptorProto(name="test/chain.proto", package="chain", syntax="proto2")
proto.message_type.add(name="Root").extension_range.add(start=100, end=536870912)
NUM_TYPES = 1100
for i in range(NUM_TYPES):
    message = proto.message_type.add(name=f"C{i}")
    if i + 1 < NUM_TYPES:
        add_field(message, "next", 1, F.TYPE_MESSAGE, type_name=f".chain.C{i + 1}")
proto.extension.add(name="chain", number=100, type=F.TYPE_MESSAGE, label=F.LABEL_OPTIONAL, extendee=".chain.Root", type_name=".chain.C0")

with open(out / "protobuf_extension_chain.mcap", "wb") as f:
    writer = Writer(f, compression=CompressionType.ZSTD, repeat_schemas=False)
    writer.start(profile="", library="clickhouse-test")
    schema = writer.register_schema("chain.Root", "protobuf", descriptor_pb2.FileDescriptorSet(file=[proto]).SerializeToString())
    writer.add_message(writer.register_channel("/chain", "protobuf", schema), START, b"\xa2\x06\x00", START, 0)
    writer.finish()

# A message with two entries of one key in each of its maps. It is two messages one after another, which is their merge.
proto = descriptor_pb2.FileDescriptorProto(name="test/repeated_key.proto", package="repeated", syntax="proto3")
part = proto.message_type.add(name="Part")
add_field(part, "a", 1, F.TYPE_INT32)
add_field(part, "b", 2, F.TYPE_INT32)
merged = proto.message_type.add(name="M")
add_field(merged, "numbers", 1, F.TYPE_MESSAGE, F.LABEL_REPEATED, ".repeated.M.NumbersEntry")
add_field(merged, "parts", 2, F.TYPE_MESSAGE, F.LABEL_REPEATED, ".repeated.M.PartsEntry")
entry = merged.nested_type.add(name="NumbersEntry")
entry.options.map_entry = True
add_field(entry, "key", 1, F.TYPE_STRING)
add_field(entry, "value", 2, F.TYPE_INT32)
entry = merged.nested_type.add(name="PartsEntry")
entry.options.map_entry = True
add_field(entry, "key", 1, F.TYPE_INT32)
add_field(entry, "value", 2, F.TYPE_MESSAGE, type_name=".repeated.Part")

pool = descriptor_pool.DescriptorPool()
pool.Add(proto)
Merged = message_factory.GetMessageClass(pool.FindMessageTypeByName("repeated.M"))
first = Merged()
first.numbers["k"] = 1
first.numbers["first"] = 5
first.parts[1].a = 1
second = Merged()
second.numbers["k"] = 2
second.numbers["last"] = 3
second.parts[1].b = 2

with open(out / "protobuf_repeated_map_key.mcap", "wb") as f:
    writer = Writer(f, compression=CompressionType.ZSTD)
    writer.start(profile="", library="clickhouse-test")
    schema = writer.register_schema("repeated.M", "protobuf", descriptor_pb2.FileDescriptorSet(file=[proto]).SerializeToString())
    payload = first.SerializeToString(deterministic=True) + second.SerializeToString(deterministic=True)
    writer.add_message(writer.register_channel("/repeated", "protobuf", schema), START, payload, START, 0)
    writer.finish()

# What the generators of JSON Schemas write besides `type` and `properties`: parts of a type in `allOf`, a value that can be null in
# `anyOf`, an enumeration in `oneOf`, unsigned integers, references with escaped names, a type inside of itself, names with dots.
SHAPE_SCHEMA = {
    "type": "object",
    "allOf": [{"$ref": "#/$defs/Base"}],
    "properties": {
        "opacity": {"anyOf": [{"type": "number"}, {"type": "null"}]},
        "level": {"oneOf": [{"title": "LOW", "const": 0}, {"title": "HIGH", "const": 1}]},
        "size": {"type": "integer", "minimum": 0},
        "center": {"description": "a comment", "allOf": [{"$ref": "#/$defs/geometry~1Point"}]},
        "anchor": {"anyOf": [{"$ref": "#/$defs/geometry~1Point"}, {"type": "null"}]},
        "value": {"anyOf": [{"type": "number"}, {"type": "string"}]},
        "children": {"type": "array", "items": {"$ref": "#"}},
        "cpu": {"type": "number"},
        "cpu.user": {"type": "number"},
        "disk": {"type": "object", "properties": {"free": {"type": "number"}}},
        "disk.used": {"type": "number"},
    },
    "required": ["opacity", "level", "size", "center", "value", "children", "cpu", "cpu.user", "disk.used"],
    "$defs": {
        "Base": {"type": "object", "properties": {"id": {"type": "integer"}, "tag": {"type": "string"}}, "required": ["id"]},
        "geometry/Point": {"type": "object", "properties": {"x": {"type": "number"}}, "required": ["x"]},
    },
}
SHAPES = [
    {"id": -1, "tag": "a", "opacity": 0.5, "level": 1, "size": 2**64 - 1, "center": {"x": 1}, "anchor": {"x": 2}, "value": 3.5,
     "children": [{"id": 7}], "cpu": 10, "cpu.user": 20, "disk": {"free": 30}, "disk.used": 40},
    {"id": 2, "opacity": None, "level": 0, "size": 0, "center": {"x": 3}, "anchor": None, "value": "text", "children": [], "cpu": 11, "cpu.user": 21,
     "disk.used": 41},
]
SEPARATOR = b"=" * 80 + b"\n"

with open(out / "schemas.mcap", "wb") as f:
    writer = Writer(f)
    writer.start(profile="", library="clickhouse-test")
    shape = writer.register_channel("/shape", "json", writer.register_schema("Shape", "jsonschema", json.dumps(SHAPE_SCHEMA).encode()))
    for i, message in enumerate(SHAPES):
        writer.add_message(shape, START + i, json.dumps(message).encode(), START, i)
    # The definitions of both types are in the schema twice.
    point = b"MSG: test_msgs/Point\nint32 x\n"
    schema = b"Point point\n" + SEPARATOR + point + SEPARATOR + point + SEPARATOR + b"MSG: test_msgs/Repeated\nPoint point\n"
    channel = writer.register_channel("/repeated", "cdr", writer.register_schema("test_msgs/msg/Repeated", "ros2msg", schema))
    writer.add_message(channel, START + 2, b"\x00\x01\x00\x00" + struct.pack("<i", 5), START, 0)
    # The elements of the array take no bytes, so a message can say that it has any number of them.
    schema = b"Nothing[] values\n" + SEPARATOR + b"MSG: test_msgs/Nothing\nuint8[0] x\n"
    channel = writer.register_channel("/no_bytes", "cdr", writer.register_schema("test_msgs/msg/NoBytes", "ros2msg", schema))
    writer.add_message(channel, START + 3, b"\x00\x01\x00\x00" + struct.pack("<I", 2**32 - 1), START, 0)
    # Two fields with one path.
    channel = writer.register_channel("/dots", "json", 0)
    for i, message in enumerate([{"a.b": 20, "a": {"b": 10}}, {"a.b": 21}, {"a": {"b": 12}}]):
        writer.add_message(channel, START + 4 + i, json.dumps(message).encode(), START, i)
    writer.finish()

# A group of proto2, which is a message with its fields between two tags, and a MessageSet, which has an extension in such a group.
proto = descriptor_pb2.FileDescriptorProto(name="test/group.proto", package="grouped", syntax="proto2")
message = proto.message_type.add(name="M")
add_field(message.nested_type.add(name="Part"), "x", 1, F.TYPE_INT32)
add_field(message, "part", 1, F.TYPE_GROUP, type_name=".grouped.M.Part")
add_field(message, "id", 2, F.TYPE_INT32)
add_field(message, "set", 3, F.TYPE_MESSAGE, type_name=".grouped.Set")
message_set = proto.message_type.add(name="Set")
message_set.options.message_set_wire_format = True
message_set.extension_range.add(start=4, end=2147483647)
add_field(proto.message_type.add(name="Item"), "x", 1, F.TYPE_INT32)
proto.extension.add(name="item", number=100, type=F.TYPE_MESSAGE, label=F.LABEL_OPTIONAL, extendee=".grouped.Set", type_name=".grouped.Item")

with open(out / "protobuf_group.mcap", "wb") as f:
    writer = Writer(f)
    writer.start(profile="", library="clickhouse-test")
    schema = writer.register_schema("grouped.M", "protobuf", descriptor_pb2.FileDescriptorSet(file=[proto]).SerializeToString())
    writer.add_message(writer.register_channel("/group", "protobuf", schema), START, b"\x0b\x08\x63\x0c\x10\x05\x1a\x08\x0b\x10\x64\x1a\x02\x08\x07\x0c", START, 0)
    writer.finish()
