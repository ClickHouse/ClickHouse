#include <Columns/ColumnCompressed.h>
#include <Common/formatReadable.h>
#include <Compression/LZ4_compress_faster.h>
#include <Compression/LZ4_decompress_faster.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_COMPRESS;
    extern const int CANNOT_DECOMPRESS;
}

static_assert(ColumnCompressed::decompress_padding_bytes >= LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER);


std::shared_ptr<Memory<>> ColumnCompressed::compressBuffer(const void * data, size_t data_size, bool force_compression)
{
    const size_t max_dest_size = LZ4::compressBound(data_size);

    if (max_dest_size > std::numeric_limits<int>::max())
        throw Exception(ErrorCodes::CANNOT_COMPRESS, "Cannot compress column of size {}", formatReadableSizeWithBinarySuffix(data_size));

    Memory<> compressed(max_dest_size);

    const size_t compressed_size = LZ4::compress(reinterpret_cast<const char *>(data), data_size, compressed.data());

    /// If compression is inefficient.
    const size_t threshold = force_compression ? 1 : 2;
    if (compressed_size * threshold > data_size)
        return {};

    /// Shrink to fit, keeping the bytes after the block that `LZ4::decompress` may read (`resize` keeps the capacity).
    auto shrank = std::make_shared<Memory<>>(compressed_size + LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER);
    memcpy(shrank->data(), compressed.data(), compressed_size);
    shrank->resize(compressed_size);

    return shrank;
}


void ColumnCompressed::decompressBuffer(
    const void * compressed_data, void * decompressed_data, size_t compressed_size, size_t decompressed_size)
{
    if (!LZ4::decompress(
            reinterpret_cast<const char *>(compressed_data),
            reinterpret_cast<char *>(decompressed_data),
            compressed_size,
            decompressed_size))
        throw Exception(ErrorCodes::CANNOT_DECOMPRESS, "Cannot decompress column");
}

}
