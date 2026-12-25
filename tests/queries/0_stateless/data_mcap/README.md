# MCAP test files

`generate.py <output directory>` writes most of the files with the reference
Python writer (`pip install mcap zstandard lz4`). The files are stored here,
because the tests do not have that library.

- `uncompressed.mcap` — 30 messages of three channels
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
- `cli_zstd.mcap` — `attachments.mcap` written again by the reference command
  line tool, which is another writer:
  `mcap filter attachments.mcap --compression=zstd --chunk-size 300 -o cli_zstd.mcap`.
- `unused_channel.mcap` — the same messages in `zstd` chunks and one more channel
  and schema without messages. The statistics count only the schemas and channels
  that have messages, as the writer of rosbag2 does, so the summary section has
  more of them than the statistics say.
- `empty.mcap` — the channels and no messages.
- `bad_summary_offset.mcap` — `uncompressed.mcap` whose Summary Offset record
  of the schemas refers to the start of the file.
- `partial_summary_offsets.mcap` — `uncompressed.mcap` without the Summary Offset
  record of the schemas.
- `padded.mcap` — `TenMessages-ch-chx-mx-pad-rch-rsh-st-sum.mcap` of the
  [conformance tests](https://github.com/foxglove/mcap/tree/main/tests/conformance/data)
  of MCAP (MIT license): its records have extra bytes at the end, which a reader
  must ignore.

`write_long_recording.py` writes a file of 1 MB with 5000 chunks,
whose summary section is longer than the part of a file that the format reads
first. The tests run it, so the file is not stored here.
