#pragma once

#include <IO/WriteBuffer.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/CompressionMethod.h>
#include <IO/WriteBufferDecorator.h>
#include <IO/Deflate/Compressor.h>


namespace DB
{

/** Compresses the data to the gzip or zlib format and writes it to the `out_` buffer.
  *
  * Every filled buffer is compressed at once into non-final DEFLATE blocks that end at a byte boundary
  * (`Deflate::Compressor::compressChunk`). The header of the format is written once, the checksum is accumulated,
  * and at the end the stream is terminated by an empty final block and the trailer. The result is a single valid
  * gzip or zlib stream, readable by any decoder.
  *
  * The matches do not cross the boundaries of the buffers. With the default size of the buffer it costs almost nothing,
  * because the window of DEFLATE is only 32 KiB, and it keeps the memory bounded by one buffer.
  *
  * The levels are from 0 (no compression) to 12, see `Deflate::Compressor`; -1 means the default level.
  */
class ZlibDeflatingWriteBuffer : public WriteBufferWithOwnMemoryDecorator
{
public:
    template <typename WriteBufferT>
    ZlibDeflatingWriteBuffer(
        WriteBufferT && out_,
        CompressionMethod compression_method,
        int compression_level,
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        char * existing_memory = nullptr, /// NOLINT(readability-non-const-parameter)
        size_t alignment = 0,
        bool compress_empty_ = true)
        : WriteBufferWithOwnMemoryDecorator(std::move(out_), buf_size, existing_memory, alignment) /// NOLINT(bugprone-move-forwarding-reference)
        , compress_empty(compress_empty_)
    {
        init(compression_method, compression_level);
    }

private:
    void init(CompressionMethod compression_method, int compression_level);

    void nextImpl() override;
    void finalFlushBefore() override;

    void writeHeader();
    void writeTrailer();

    Deflate::Compressor compressor;
    CompressionMethod method = CompressionMethod::None;
    /// CRC-32 (gzip) or Adler-32 (zlib) of the data.
    UInt32 checksum = 0;
    UInt64 total_in = 0;
    bool header_written = false;
    /// Writing of a chunk has failed, the output is broken.
    bool compression_failed = false;
    bool compress_empty = true;
    Memory<> scratch;
};

}
