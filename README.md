Charts for the pull request that adds the experimental `MinLZ` compression codec (branch `minlz-codec`):
compression speed and decompression speed against the compression ratio for `LZ4`, `ZXC`, `ZSTD` and `MinLZ`.

Geometric mean over samples of five datasets (hits, Amazon reviews, OnTime, NOAA, Bluesky), AWS Graviton4, one core.
The numbers are in the description and in the comments of the pull request, which show these images.

- `minlz_compression_speed_vs_ratio.png`, `minlz_decompression_speed_vs_ratio.png`: the first version of the codec,
  a wrapper over the Rust library, with levels -1 and 1 to 7.
- `minlz_cpp_compression_speed_vs_ratio.png`, `minlz_cpp_decompression_speed_vs_ratio.png`: the codec rewritten in
  C++, with levels -1, 1 and 2; the hollow points are the same levels with the Rust library.

This branch holds only the images and is not meant to be merged.
