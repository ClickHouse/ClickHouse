# MCAP test files

`generate.py <output directory>` writes most of the files with the reference
Python writer (`pip install mcap zstandard lz4`). The files are stored here,
because the tests do not have that library.

- `attachments.mcap` — 30 messages of three channels (`/imu` with a JSON
  schema, `/pose` with a ROS 2 schema and channel metadata, `/log` without a
  schema) in `zstd` chunks of about 256 bytes, with a metadata record and two
  attachments between them, and with a summary section that has statistics and
  indexes of the chunks, of the attachments and of the metadata record.
- `unchunked.mcap` — the same messages outside of chunks.
- `no_summary.mcap` — the same messages in `zstd` chunks without indexes,
  without a summary section and without checksums.
- `cli_zstd.mcap` — `attachments.mcap` written again by the reference command
  line tool, which is another writer:
  `mcap filter attachments.mcap --compression=zstd --chunk-size 300 -o cli_zstd.mcap`.
- `empty.mcap` — the channels and no messages.
- `padded.mcap` — `TenMessages-ch-chx-mx-pad-rch-rsh-st-sum.mcap` of the
  [conformance tests](https://github.com/foxglove/mcap/tree/main/tests/conformance/data)
  of MCAP (MIT license): its records have extra bytes at the end, which a reader
  must ignore.
