Charts for the pull request that adds the experimental `MinLZ` compression codec (branch `minlz-codec`):
compression speed and decompression speed against the compression ratio for `LZ4`, `ZXC`, `ZSTD` and `MinLZ`.

Geometric mean over samples of five datasets (hits, Amazon reviews, OnTime, NOAA, Bluesky), one core.
The numbers are in the description and in the comments of the pull request, which show these images.

- `minlz_compression_speed_vs_ratio.png`, `minlz_decompression_speed_vs_ratio.png`: AWS Graviton4, the first version
  of the codec, a wrapper over the Rust library, with levels -1 and 1 to 7.
- `minlz_cpp_compression_speed_vs_ratio.png`, `minlz_cpp_decompression_speed_vs_ratio.png`: AWS Graviton4, the codec
  rewritten in C++, with levels -1, 1 and 2; the hollow points are the same levels with the Rust library.
- `minlz_cpp_x86_compression_speed_vs_ratio.png`, `minlz_cpp_x86_decompression_speed_vs_ratio.png`: the same on
  x86-64 (AWS c7i.16xlarge, Intel Xeon Platinum 8488C); the hollow points are all the levels of the Rust library,
  -1 and 1 to 7.
- `minlz_cpp2_compression_speed_vs_ratio.png`, `minlz_cpp2_decompression_speed_vs_ratio.png` (AWS Graviton4) and
  `minlz_cpp2_x86_compression_speed_vs_ratio.png`, `minlz_cpp2_x86_decompression_speed_vs_ratio.png` (the Xeon):
  the codec in C++ after the change of its decoder, which made the decompression 2% to 4% faster on Graviton4
  and 5% to 7% faster on the Xeon.
- `minlz_entropy_compression_speed_vs_ratio.png`, `minlz_entropy_decompression_speed_vs_ratio.png`: AWS Graviton4,
  the codec in C++ with the levels 4 to 7 (blocks with entropy coding) added to the levels -1, 1 and 2; the hollow
  points are the levels 4 to 7 of the Rust library, measured in the first version of the pull request.
  These are the current ones for Graviton4.
- `minlz_entropy_x86_compression_speed_vs_ratio.png`, `minlz_entropy_x86_decompression_speed_vs_ratio.png`: the same
  on x86-64 (AWS c7i.16xlarge, Intel Xeon Platinum 8488C), with the kernels with AVX2 of the entropy coder; the
  hollow points are the levels 4 to 7 of the Rust library, which has kernels with AVX-512.
- `minlz_avx512_x86_compression_speed_vs_ratio.png`, `minlz_avx512_x86_decompression_speed_vs_ratio.png`: the same
  machine, with the kernels with AVX-512 of the levels 4 to 7, chosen when the code runs; the hollow points are
  the levels 4 to 7 of the Rust library with its kernels with AVX-512. These are the current ones for x86-64.

This branch holds only the images and is not meant to be merged.
