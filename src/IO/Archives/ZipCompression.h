#pragma once

#include <base/types.h>
#include <memory>


namespace DB
{
class ReadBuffer;
class WriteBuffer;

/** The compression of the entries of zip archives: the methods `store`, `deflate`, `bzip2`, `lzma`, `zstd` and `xz`.
  *
  * The data errors are reported as exceptions with the code `CANNOT_UNPACK_ARCHIVE` and a message without
  * the name of the archive, or with the code of the decoder of the method: `ZipArchiveReader` adds the name.
  */
namespace ZipCompression
{

/// False if the method is unknown or its library is not built in.
bool isMethodSupported(UInt16 method);

/** Returns a buffer that decompresses `in`, or `in` itself for the method `store`.
  * `in` must end where the compressed data ends: anything after the end of the compressed stream is an error.
  * `flags` is the general purpose bit flag of the entry, and `uncompressed_size` is its size according to the archive:
  * the method `lzma` needs them to find the end of the stream.
  */
std::unique_ptr<ReadBuffer> createDecompressingReadBuffer(std::unique_ptr<ReadBuffer> in, UInt16 method, UInt16 flags, UInt64 uncompressed_size);

/// The levels of the methods other than `zstd` are from 1 to 9, and `DEFAULT_LEVEL` is for the default of the method.
/// `zstd` has its own range. The level 0 is not a level of any method: such entries are stored without compression.
constexpr int DEFAULT_LEVEL = -1;

bool isLevelValid(UInt16 method, int level);

/// Returns a buffer that compresses to `out` and finalizes it at the end, or `out` itself for the method `store`.
std::unique_ptr<WriteBuffer> createCompressingWriteBuffer(std::unique_ptr<WriteBuffer> out, UInt16 method, int level);

}

}
