#include <IO/DeflateOneShot.h>

#include <Common/Exception.h>
#include <IO/CodecMemoryTracking.h>
#include <IO/Deflate/Deflate.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_COMPRESS;
    extern const int CANNOT_DECOMPRESS;
    extern const int ARGUMENT_OUT_OF_BOUND;
    extern const int NOT_IMPLEMENTED;
}

namespace DeflateOneShot
{

namespace
{

Deflate::Format getFormat(CompressionMethod method)
{
    switch (method)
    {
        case CompressionMethod::Gzip:
            return Deflate::Format::Gzip;
        case CompressionMethod::Zlib:
            return Deflate::Format::Zlib;
        default:
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Only the gzip and zlib (deflate) formats are supported");
    }
}

}

void decompress(CompressionMethod method, const char * src, size_t src_size, char * out, size_t uncompressed_size)
{
    const Deflate::Format format = getFormat(method);
    const char * const name = format == Deflate::Format::Gzip ? "gzip" : "zlib";

    Deflate::Decompressor decompressor;
    switch (Deflate::decompress(decompressor, format, src, src_size, out, uncompressed_size))
    {
        case Deflate::Result::Success:
            break;
        case Deflate::Result::BadData:
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Malformed {} stream", name);
        case Deflate::Result::ShortOutput:
        case Deflate::Result::InsufficientSpace:
            throw Exception(
                ErrorCodes::CANNOT_DECOMPRESS,
                "Decompressed {} stream does not match the expected size of {} bytes",
                name, uncompressed_size);
    }
}

size_t compressBound(CompressionMethod method, size_t src_size)
{
    return Deflate::compressBound(getFormat(method), src_size);
}

size_t compress(CompressionMethod method, int level, const char * src, size_t src_size, char * out, size_t out_capacity)
{
    const Deflate::Format format = getFormat(method);

    if (level < Deflate::Compressor::MIN_LEVEL || level > Deflate::Compressor::MAX_LEVEL)
        throw Exception(ErrorCodes::ARGUMENT_OUT_OF_BOUND, "Compression level must be in range [{}, {}], got {}",
            Deflate::Compressor::MIN_LEVEL, Deflate::Compressor::MAX_LEVEL, level);

    Deflate::Compressor compressor(level, codecMemoryWithTracking());
    if (!compressor.isValid())
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot allocate memory for the compressor with the level {}", level);

    const size_t written = Deflate::compress(compressor, format, src, src_size, out, out_capacity);
    if (written == 0)
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "The output buffer of {} bytes is too small", out_capacity);

    return written;
}

}

}
