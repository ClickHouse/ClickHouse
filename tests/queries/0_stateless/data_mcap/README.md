# MCAP test files

`generate.py <output directory>` writes the files of the tests. The tests run it, so these files are not stored here.

- `valid/` — recordings that differ in the optional parts of the summary section, named by that part.
- `malformed/` — files with one damaged place, named by that place. A read without the `chunks` column is an error.
- `damaged_chunk_index.mcap`, `chunk_outside_of_data.mcap` — files that can be read only without the `chunks` column.

Two files are stored, because other writers wrote them:

- `attachments.mcap` — 30 messages of three channels in `zstd` chunks, two attachments and a metadata record,
  written by the reference Python writer (`pip install mcap`).
- `cli_zstd.mcap` — the same recording written by the reference command line tool:
  `mcap filter attachments.mcap --compression=zstd --chunk-size 300 -o cli_zstd.mcap`.
