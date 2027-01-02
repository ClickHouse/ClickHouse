#include <IO/ZlibDeflatingWriteBuffer.h>

#include <Common/Exception.h>
#include <IO/CodecMemoryTracking.h>
#include <IO/Deflate/Checksums.h>
#include <base/unaligned.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ZLIB_DEFLATE_FAILED;
}

namespace
{
    /// The header of zlib: the method is DEFLATE with the window of 32 KiB, no preset dictionary; the level is advisory.
    constexpr UInt8 ZLIB_HEADER[2] = {0x78, 0x9c};
    /// The minimal header of gzip: the magic, the method is DEFLATE, no flags, no modification time, no extra flags, an unknown OS.
    constexpr UInt8 GZIP_HEADER[10] = {0x1f, 0x8b, 0x08, 0x00, 0, 0, 0, 0, 0x00, 0xff};
    /// An empty final block with the static Huffman codes: it terminates the stream.
    constexpr UInt8 FINAL_BLOCK[2] = {0x03, 0x00};
}

void ZlibDeflatingWriteBuffer::init(CompressionMethod compression_method, int compression_level)
{
    method = compression_method;

    if (method != CompressionMethod::Gzip && method != CompressionMethod::Zlib)
        throw Exception(ErrorCodes::ZLIB_DEFLATE_FAILED, "ZlibDeflatingWriteBuffer supports only the gzip and zlib formats");

    if (compression_level == -1)
        compression_level = Deflate::Compressor::DEFAULT_LEVEL;

    if (compression_level < Deflate::Compressor::MIN_LEVEL || compression_level > Deflate::Compressor::MAX_LEVEL)
        throw Exception(ErrorCodes::ZLIB_DEFLATE_FAILED, "Compression level {} is out of range for {}",
            compression_level, toContentEncodingName(method));

    compressor = Deflate::Compressor(compression_level, codecMemoryWithTracking());
    if (!compressor.isValid())
        throw Exception(ErrorCodes::ZLIB_DEFLATE_FAILED, "Cannot allocate memory for the compressor with the level {}", compression_level);

    /// CRC-32 starts with 0, and Adler-32 with 1.
    checksum = method == CompressionMethod::Gzip ? 0 : 1;

    scratch.resize(Deflate::Compressor::compressChunkBound(memory.size()));
}

void ZlibDeflatingWriteBuffer::writeHeader()
{
    if (method == CompressionMethod::Gzip)
        out->write(reinterpret_cast<const char *>(GZIP_HEADER), sizeof(GZIP_HEADER));
    else
        out->write(reinterpret_cast<const char *>(ZLIB_HEADER), sizeof(ZLIB_HEADER));
    header_written = true;
}

void ZlibDeflatingWriteBuffer::writeTrailer()
{
    if (method == CompressionMethod::Gzip)
    {
        /// CRC-32 and the size of the data modulo 2^32, both little-endian.
        char trailer[8];
        unalignedStoreLittleEndian<UInt32>(trailer, checksum);
        unalignedStoreLittleEndian<UInt32>(trailer + 4, static_cast<UInt32>(total_in));
        out->write(trailer, sizeof(trailer));
    }
    else
    {
        /// Adler-32, big-endian.
        char trailer[4];
        unalignedStoreBigEndian<UInt32>(trailer, checksum);
        out->write(trailer, sizeof(trailer));
    }
}

void ZlibDeflatingWriteBuffer::nextImpl()
{
    /// After a failure the output is already broken, so the remaining data is discarded.
    if (!offset() || compression_failed)
        return;

    try
    {
        if (!header_written)
            writeHeader();

        const char * data = working_buffer.begin();
        const size_t size = offset();

        const size_t bound = Deflate::Compressor::compressChunkBound(size);
        if (scratch.size() < bound)
            scratch.resize(bound);

        const size_t written = compressor.compressChunk(data, size, scratch.data(), scratch.size());
        if (written == 0)
            throw Exception(ErrorCodes::ZLIB_DEFLATE_FAILED, "Cannot compress a chunk of {} bytes", size);

        out->write(scratch.data(), written);

        /// The state of the trailer is advanced only after the chunk has been written.
        if (method == CompressionMethod::Gzip)
            checksum = Deflate::crc32(checksum, data, size);
        else
            checksum = Deflate::adler32(checksum, data, size);
        total_in += size;
    }
    catch (...)
    {
        /// Do not try to write next time after an exception, and do not finish the stream with a trailer:
        /// the output may contain a part of the chunk, so it is already broken.
        compression_failed = true;
        position() = working_buffer.begin();
        throw;
    }
}

void ZlibDeflatingWriteBuffer::finalFlushBefore()
{
    next();

    /// A chunk has failed: do not emit the final block and the trailer, because the trailer would advertise
    /// the data that was never written. A truncated stream is detected by any decompressor.
    if (compression_failed)
        return;

    /// No data was ever written: maybe an empty stream is not needed.
    if (!header_written)
    {
        if (!compress_empty)
            return;
        writeHeader();
    }

    out->write(reinterpret_cast<const char *>(FINAL_BLOCK), sizeof(FINAL_BLOCK));
    writeTrailer();
}

}
