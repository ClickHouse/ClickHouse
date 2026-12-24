#pragma once

#include <IO/CompressionMethod.h>

#include <cstddef>


/** Compression and decompression of a whole buffer in the gzip and zlib formats.
  *
  * Use it when the whole input is in memory and, for decompression, the exact size of the result is known
  * (a page of Parquet, for example). For the data of unknown size, use `ZlibDeflatingWriteBuffer` and
  * `ZlibInflatingReadBuffer`.
  *
  * Only `CompressionMethod::Gzip` and `CompressionMethod::Zlib` are accepted.
  */
namespace DB::DeflateOneShot
{

/// Decompress exactly `uncompressed_size` bytes into `out`.
/// Throws `CANNOT_DECOMPRESS` if the data is invalid or if the size of the result is different.
void decompress(CompressionMethod method, const char * src, size_t src_size, char * out, size_t uncompressed_size);

/// The upper bound of the size of the result of `compress` for `src_size` bytes.
size_t compressBound(CompressionMethod method, size_t src_size);

/// Compress `src` into `out`, which must have at least `compressBound` bytes. The levels are from 0 to 12.
/// Returns the size of the result. Throws `CANNOT_COMPRESS` if `out_capacity` is not enough.
size_t compress(CompressionMethod method, int level, const char * src, size_t src_size, char * out, size_t out_capacity);

}
