Charts for https://github.com/ClickHouse/ClickHouse/pull/137004 (the experimental `MISA77` compression codec):
compression speed and decompression speed against the compression ratio for `LZ4`, `ZXC`, `ZSTD` and `MISA77`.

Geometric mean over samples of five datasets (hits, Amazon reviews, OnTime, NOAA, Bluesky), AWS Graviton4, one core.
The numbers are in the description of the pull request, which shows these images.

This branch holds only the images and is not meant to be merged.
