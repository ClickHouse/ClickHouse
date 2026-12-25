# MCAP test files

`generate.py <output directory>` writes most of the files with the reference
Python writer (`pip install mcap zstandard lz4 mcap-ros2-support mcap-protobuf-support`). The files are stored here,
because the tests do not have that library.

- `zstd.mcap`, `lz4.mcap`, `uncompressed.mcap` — 30 messages of three channels
  (`/imu` with a JSON schema, `/pose` with a ROS 2 schema and channel metadata,
  `/log` without a schema) in chunks of about 256 bytes, with chunk indexes,
  message indexes, statistics and a summary section.
- `unchunked.mcap` — the same messages outside of chunks.
- `no_summary.mcap` — the same messages in `zstd` chunks without indexes,
  without a summary section and without checksums.
- `no_summary_offsets.mcap` — the same messages in `zstd` chunks. The summary
  section does not have the offsets of its groups.
- `attachments.mcap` — the same messages with a metadata record and two
  attachments between them, and with the checksum of the data section.
- `cli_zstd.mcap`, `cli_lz4.mcap` — `attachments.mcap` written again by the
  reference command line tool, which is another writer:
  `mcap filter attachments.mcap --compression=zstd --chunk-size 300 -o cli_zstd.mcap`.
- `unused_channel.mcap` — the messages of `zstd.mcap` and one more channel and
  schema without messages. The statistics count only the schemas and channels
  that have messages, as the writer of rosbag2 does, so the summary section has
  more of them than the statistics say.
- `unused_schema.mcap` — `unused_channel.mcap` without the schema of the
  channel that has no messages in the summary section. The data section still
  has it.
- `repeated_channel.mcap` — `unused_schema.mcap` with the Channel record of the
  channel without messages once more, outside of chunks at the end of the data
  section. Its schema is only in the first chunk.
- `padded_message_index.mcap` — a message in a chunk and a message outside of
  it. The message index of the chunk has 16 extra bytes at the end, which a
  reader must ignore, and an entry of a message index has as many bytes.
- `wrong_statistics.mcap`, `wrong_statistics_unchunked.mcap`,
  `wrong_statistics_empty_chunk.mcap` — the same two messages. The times of the
  first and of the last message are zero in the statistics. The second file has
  no chunks. The chunk of the third one has no messages, they are outside of it.
- `messages_around_chunks.mcap` — five messages, one per millisecond. The second
  and the fourth are in chunks, the others are before, between and after these
  chunks.
- `missing_chunk_index.mcap` — the same file, whose summary section does not
  have the first chunk.
- `ros2.mcap` — ROS 2 messages written by the reference encoder
  (`mcap-ros2-support`). The type of the channel `/sample` has every kind of
  field: nested messages, strings, arrays of a fixed and of a variable size, a
  message type without fields, constants and a default value. One message has
  an array of 5000 bytes, a `NaN` and an infinity.
- `protobuf.mcap` — Protobuf messages written by the reference encoder
  (`mcap-protobuf-support`), with an enum, a nested message, repeated fields, a
  map, a `oneof`, an optional field and a `bytes` field of 5000 bytes.
- `protobuf_maps.mcap` — one empty Protobuf message of a schema with 600
  message types, each with a map whose values have the next type.
- `protobuf_extensions.mcap` — three Protobuf messages of a proto2 schema with
  extensions: a number, a repeated string, a message and a repeated message,
  and an extension of a nested message. The first message has no extensions,
  and the last one has only the repeated string.
- `protobuf_extension_chain.mcap` — one Protobuf message with an extension
  whose type starts a chain of 1100 message types, each the type of a field
  of the previous one.
- `protobuf_repeated_map_key.mcap` — one Protobuf message that has two entries
  of one key in a map of numbers and in a map of messages.
- `other_encodings.mcap` — one message in each of the channels that the format
  does not decode (`wstring`, `ros2idl`, XCDR2, ROS 1, a JSON array), a CDR
  message in big endian and a JSON object.
- `typed_json.mcap` — JSON messages for the columns that are made by the schema
  of a topic. The JSON Schema of `/state` has references, required fields and a
  field that can be null. `/short` has a part of these fields and no schema.
  `/mixed` has two channels with different schemas.
- `typed_protobuf.mcap` — three Protobuf messages for the same: with all the
  fields, with one field, and with an enum number that the schema does not name.
  The type has times, messages that can be absent, a map and a message type
  inside of itself.
- `protobuf_group.mcap` — one Protobuf message of a proto2 schema with a group
  and a MessageSet.
- `schemas.mcap` — schemas that other writers make. The JSON Schema of `/shape`
  has `allOf`, `anyOf`, `oneOf`, references with escaped names, a type inside of
  itself and names with dots. The ROS 2 schema of `/repeated` has each
  definition twice. The one of `/no_bytes` has an array of a type whose values
  take no bytes, and the message says that the array has 2^32 - 1 elements.
  The first JSON message of `/dots` has two fields with the path `a.b`.
- `damaged_message.mcap` — a CDR message that ends in the middle of a value.
- `empty.mcap` — the channels and no messages.
- `large_messages.mcap` — 20 messages of 64 KiB each.
- `many_chunks.mcap` — 1280 messages of 64 KiB each in 80 chunks of 1 MiB, so
  that several threads read the file. The messages compress to 72 KB.
- `bad_crc.mcap` — `uncompressed.mcap` with one byte of a message changed, so
  the checksum of its chunk does not match.
- `bad_summary_offset.mcap` — `uncompressed.mcap` whose Summary Offset record
  of the schemas refers to the start of the file.
- `partial_summary_offsets.mcap` — `uncompressed.mcap` without the Summary Offset
  record of the schemas.
- `nested_arrays.mcap` — three ROS 2 messages with arrays inside a message and
  inside an array of messages.
- `padded.mcap` — `TenMessages-ch-chx-mx-pad-rch-rsh-st-sum.mcap` of the
  [conformance tests](https://github.com/foxglove/mcap/tree/main/tests/conformance/data)
  of MCAP (MIT license): its records have extra bytes at the end, which a reader
  must ignore.

`write_long_recording.py` writes a file of 1 MB with 5000 chunks,
whose summary section is longer than the part of a file that the format reads
first. The tests run it, so the file is not stored here.
