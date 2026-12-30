#pragma once

#include <IO/Deflate/Checksums.h>
#include <IO/Deflate/Compressor.h>
#include <IO/Deflate/Decompressor.h>


/** An implementation of the DEFLATE compression (RFC 1951) and of its two containers,
  * zlib (RFC 1950) and gzip (RFC 1952), that replaces the libraries zlib (zlib-ng) and libdeflate.
  *
  * The parts:
  *   `Compressor`    the compressor to the raw DEFLATE format, see Compressor.h;
  *   `Decompressor`  the decoder of the raw DEFLATE format, see Decompressor.h;
  *   `crc32`, `adler32`  the checksums of the containers, see Checksums.h;
  *   this header     compression and decompression of a whole buffer in any of the three formats;
  *   `compat/zlib.h` the API of zlib for the third-party libraries written against it.
  *
  * The library is self-contained: it depends only on the headers from `base`, does not throw exceptions by itself
  * (only the function for allocation that is given by the caller can throw),
  * and allocates memory only for the state of a compressor.
  *
  * The formats and the basic algorithms are the classic ones by Phil Katz, Jean-loup Gailly and Mark Adler.
  * The design of the decoder and the match finders, the parsing strategies and their parameters follow
  * libdeflate by Eric Biggers: the compressor produces the same output as libdeflate at the same level,
  * and it is tested for that. The license of libdeflate is in the file `LICENSE.libdeflate`.
  */
namespace DB::Deflate
{

enum class Format : UInt8
{
    /// The raw DEFLATE stream.
    Raw,
    /// The zlib container: a header of two bytes, and Adler-32 of the data at the end.
    Zlib,
    /// The gzip container: a header of ten bytes or more, and CRC-32 with the size of the data at the end.
    Gzip,
};

enum class Result : UInt8
{
    Success,
    /// The compressed data is invalid, or it is truncated, or the checksum does not match.
    BadData,
    /// The data was decompressed, but it is shorter than the output buffer, and the exact size was required.
    ShortOutput,
    /// The output buffer is too small for the decompressed data.
    InsufficientSpace,
};

const char * toString(Result result);

/// The upper bound of the size of the result of `compress` for an input of the given size.
size_t compressBound(Format format, size_t in_size);

/// Compress the whole input. Returns the size of the result, or 0 if it does not fit into the output.
size_t compress(Compressor & compressor, Format format, const void * in, size_t in_size, void * out, size_t out_capacity);

/** Decompress a whole stream.
  *
  * If `out_used` is null, the decompressed data must have exactly the size `out_capacity`; otherwise, it may be shorter,
  * and its size is returned there. The input may be longer than the stream: the size of the stream is returned
  * in `in_used` if it is not null.
  */
Result decompress(
    Decompressor & decompressor, Format format, const void * in, size_t in_size, void * out, size_t out_capacity,
    size_t * in_used = nullptr, size_t * out_used = nullptr);

}
