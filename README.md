Charts for https://github.com/ClickHouse/ClickHouse/pull/137004 (the experimental `MISA77` compression codec):
compression speed and decompression speed against the compression ratio.

- `misa77_light2_x86_*.png`: `LZ4`, `ZXC`, `MinLZ`, `ZSTD` and `MISA77` with the format of ClickHouse for levels 1 to 5,
  on x86-64 (AWS c7i, Intel Sapphire Rapids); the hollow points are the same levels with the light format of the library.
- `misa77_light2_*.png` (without `x86`): the same on AWS Graviton4.
- `misa77_*_speed_vs_ratio.png`: the first measurement, with the light format of the library, on AWS Graviton4.

Geometric mean over samples of five datasets (hits, Amazon reviews, OnTime, NOAA, Bluesky), one core.
The numbers are in the description of the pull request, which shows these images.

This branch holds only the images and is not meant to be merged.
