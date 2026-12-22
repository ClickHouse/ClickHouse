# MCAP test files

`generate.py <output directory>` writes most of the files with the reference
Python writer (`pip install mcap zstandard lz4`). The files are stored here,
because the tests do not have that library.

- `zstd.mcap`, `lz4.mcap`, `uncompressed.mcap` — 30 messages of three channels
  (`/imu` with a JSON schema, `/pose` with a ROS 2 schema and channel metadata,
  `/log` without a schema) in chunks of about 256 bytes, with chunk indexes,
  message indexes, statistics and a summary section.
- `unchunked.mcap` — the same messages outside of chunks.
- `no_summary.mcap` — the same messages in `zstd` chunks without indexes,
  without a summary section and without checksums.
- `attachments.mcap` — the same messages with a metadata record and two
  attachments between them, and with the checksum of the data section.
- `cli_zstd.mcap`, `cli_lz4.mcap` — `attachments.mcap` written again by the
  reference command line tool, which is another writer:
  `mcap filter attachments.mcap --compression=zstd --chunk-size 300 -o cli_zstd.mcap`.
- `unused_channel.mcap` — the messages of `zstd.mcap` and one more channel and
  schema without messages. The statistics count only the schemas and channels
  that have messages, as the writer of rosbag2 does, so the summary section has
  more of them than the statistics say.
- `empty.mcap` — the channels and no messages.
- `large_messages.mcap` — 20 messages of 64 KiB each.
- `bad_crc.mcap` — `uncompressed.mcap` with one byte of a message changed, so
  the checksum of its chunk does not match.
- `padded.mcap` — `TenMessages-ch-chx-mx-pad-rch-rsh-st-sum.mcap` of the
  [conformance tests](https://github.com/foxglove/mcap/tree/main/tests/conformance/data)
  of MCAP (MIT license): its records have extra bytes at the end, which a reader
  must ignore.
