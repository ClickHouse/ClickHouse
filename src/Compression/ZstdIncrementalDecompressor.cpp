#include <Compression/ZstdIncrementalDecompressor.h>
/// The bufferless decompression API is not in the stable ABI of zstd, which is linked statically from contrib.
#define ZSTD_STATIC_LINKING_ONLY
#include <zstd.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>

#include <algorithm>
#include <string>

namespace CurrentMetrics
{
    extern const Metric Decompressing;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_DECOMPRESS;
}

namespace
{

constexpr size_t max_frames_to_decompress_at_once = 64;

}

void ZstdIncrementalDecompressor::relocateSource(const char * new_source)
{
    source = new_source;
    source_size -= source_pos;
    source_pos = 0;
}

void ZstdIncrementalDecompressor::reset()
{
    if (!in_progress)
        return;

    if (decompressed && decompressed < dest_size)
        next_frames_to_decompress_at_once = 1;

    in_progress = false;
}

bool ZstdIncrementalDecompressor::start(const char * source_, size_t source_size_, char * dest_, size_t dest_size_)
{
    reset();

    if (frames_to_decompress_at_once)
    {
        --frames_to_decompress_at_once;
        return false;
    }

    /// Several frames, skippable frames and trailing data are left to the one-shot decompression.
    if (ZSTD_findFrameCompressedSize(source_, source_size_) != source_size_)
        return false;

    if (ZSTD_getFrameContentSize(source_, source_size_) != dest_size_)
        return false;

    if (!context)
    {
        context.reset(ZSTD_createDCtx());
        if (!context)
            return false;
    }

    in_progress = true;
    source = source_;
    source_size = source_size_;
    source_pos = 0;
    dest = dest_;
    dest_size = dest_size_;
    decompressed = 0;

    bool ok = !ZSTD_isError(ZSTD_decompressBegin(context.get()));
    while (ok && ZSTD_nextInputType(context.get()) == ZSTDnit_frameHeader)
    {
        const size_t src_size = ZSTD_nextSrcSizeToDecompress(context.get());
        ok = src_size != 0 && src_size <= source_size - source_pos
            && ZSTD_decompressContinue(context.get(), dest, dest_size, source + source_pos, src_size) == 0;
        source_pos += src_size;
    }

    if (!ok || ZSTD_nextInputType(context.get()) != ZSTDnit_blockHeader)
    {
        reset();
        return false;
    }
    return true;
}

size_t ZstdIncrementalDecompressor::decompressAtLeast(size_t min_bytes)
{
    if (!in_progress)
        return decompressed;

    CurrentMetrics::Increment metric_increment(CurrentMetrics::Decompressing);

    const size_t decompressed_before = decompressed;
    /// When the destination is full, the frame may still have stages without output (the content checksum).
    size_t src_size = 0;
    while (decompressed < min_bytes || decompressed == decompressed_before || decompressed == dest_size)
    {
        src_size = ZSTD_nextSrcSizeToDecompress(context.get());
        if (src_size == 0)
            break;
        if (src_size > source_size - source_pos)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ZSTD-encoded data: the frame is truncated");

        const size_t res = ZSTD_decompressContinue(
            context.get(), dest + decompressed, dest_size - decompressed, source + source_pos, src_size);
        if (ZSTD_isError(res))
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress ZSTD-encoded data: {}", std::string(ZSTD_getErrorName(res)));

        source_pos += src_size;
        decompressed += res;
    }

    if (src_size == 0)
    {
        if (decompressed != dest_size)
            throw Exception(ErrorCodes::CANNOT_DECOMPRESS,
                "Cannot decompress ZSTD-encoded data: the size after decompression ({}) is different than the expected size ({})",
                decompressed, dest_size);
        chassert(source_pos == source_size);
        frames_to_decompress_at_once = next_frames_to_decompress_at_once;
        next_frames_to_decompress_at_once = std::min(2 * next_frames_to_decompress_at_once, max_frames_to_decompress_at_once);
        reset();
    }

    return decompressed;
}

}
