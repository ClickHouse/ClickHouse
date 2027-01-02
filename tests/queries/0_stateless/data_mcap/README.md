# MCAP test files

`generate.py <output directory>` writes the files of the tests. The tests run it, so these files are not stored here.

- `valid/` — recordings that differ in the optional parts of the summary section, named by that part.
- `malformed/` — files with one damaged place, named by that place. Every read is an error.
- `damaged_chunk_index.mcap`, `chunk_*.mcap` — files that can be read only without the `chunks` column.
- `messages/` — files for the `MCAP` format, described in the script.

Eleven small files are stored, because other programs wrote them:

- `attachments.mcap` — 30 messages of three channels in `zstd` chunks, two attachments and a metadata record,
  written by the reference Python writer (`pip install mcap`). The channels are `/imu` with a JSON schema, `/pose` with a
  ROS 2 schema and channel metadata, and `/log` without a schema.
- `cli_zstd.mcap`, `cli_lz4.mcap` — the same recording written by the reference command line tool:
  `mcap filter attachments.mcap --compression=zstd --chunk-size 300 -o cli_zstd.mcap`.
- `zstd.mcap`, `lz4.mcap`, `uncompressed.mcap` — the same messages in chunks of about 256 bytes, without attachments, written by
  the Python writer.
- `unchunked.mcap` — the same messages outside of chunks.
- `no_summary.mcap` — the same messages in `zstd` chunks without indexes, a summary section and checksums.
- `ros2.mcap` — ROS 2 messages with every kind of field, written by `mcap-ros2-support`.
- `protobuf.mcap` — Protobuf messages with an enum, a nested message, repeated fields, a map, a `oneof` and an optional field,
  written by `mcap-protobuf-support`.
- `padded.mcap` — `TenMessages-ch-chx-mx-pad-rch-rsh-st-sum.mcap` of the
  [conformance tests](https://github.com/foxglove/mcap/tree/main/tests/conformance/data) of MCAP (MIT license). Its records have
  extra bytes at the end, which a reader must ignore.
