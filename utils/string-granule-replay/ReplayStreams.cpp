#include <ReplayStreams.h>

#include <base/unaligned.h>
#include <Common/Exception.h>
#include <lz4.h>
#include <zstd.h>

namespace DB::ErrorCodes
{
    extern const int CANNOT_COMPRESS;
}

namespace DB::StringGranules
{
namespace
{
constexpr size_t max_block = 1 << 20;
constexpr size_t min_block = 1 << 16;
constexpr size_t frame = 16 + 9;

size_t compressZstd(std::span<const char> data, PaddedPODArray<char> & scratch, int level)
{
    scratch.resize(ZSTD_compressBound(data.size()));
    size_t bytes = ZSTD_compress(scratch.data(), scratch.size(), data.data(), data.size(), level);
    if (ZSTD_isError(bytes))
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "ZSTD failed with {}", ZSTD_getErrorName(bytes));
    return bytes + frame;
}
}

void ReplayStream::flush()
{
    if (block.empty())
        return;
    scratch.resize(LZ4_compressBound(static_cast<int>(block.size())));
    int bytes = LZ4_compress_default(block.data(), scratch.data(), static_cast<int>(block.size()), static_cast<int>(scratch.size()));
    if (!bytes)
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "LZ4 compression failed");
    size.lz4 += bytes + frame;
    size.zstd += compressZstd({block.data(), block.size()}, scratch, 1);
    size.raw += block.size();
    block.clear();
}

void ReplayStream::mark(size_t rows)
{
    if (block.size() >= min_block)
        flush();
    for (size_t i = 0; i < marks.size(); ++i)
    {
        auto & buffer = marks[i];
        for (UInt64 field : {i == 0 ? size.lz4 : size.zstd, block.size(), rows})
        {
            size_t offset = buffer.size();
            buffer.resize(offset + sizeof(UInt64));
            unalignedStoreLittleEndian<UInt64>(buffer.data() + offset, field);
        }
    }
}

void ReplayStream::append(std::span<const char> bytes)
{
    while (!bytes.empty())
    {
        size_t count = std::min(max_block - block.size(), bytes.size());
        block.insert(bytes.data(), bytes.data() + count);
        bytes = bytes.subspan(count);
        if (block.size() == max_block)
            flush();
    }
}

StreamSize ReplayStream::finish()
{
    mark(0);
    flush();
    size.raw += marks[0].size();
    for (size_t i = 0; i < marks.size(); ++i)
    {
        std::span<const char> bytes(marks[i].data(), marks[i].size());
        while (!bytes.empty())
        {
            size_t length = std::min(bytes.size(), min_block);
            (i == 0 ? size.lz4 : size.zstd) += compressZstd(bytes.first(length), scratch, 3);
            bytes = bytes.subspan(length);
        }
    }
    return size;
}

}
