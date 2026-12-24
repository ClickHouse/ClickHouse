#include <Compression/LZ4_compress_faster.h>
#include <Compression/LZ4_decompress_faster.h>

#include <base/types.h>

#include <lz4.h>

#include <cstdlib>
#include <cstring>

/// A fuzzer of `LZ4::compress`, without the codec around it: the data is compressed, the block is read by
/// the lz4 library and by `LZ4::decompress`, and both must give the data back.
/// The buffers are of exactly the sizes that the functions are told, so that a sanitizer sees
/// every read and write outside of them.

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

namespace
{

struct ExactBuffer
{
    UInt8 * data;

    explicit ExactBuffer(size_t size)
        : data(static_cast<UInt8 *>(malloc(size ? size : 1))) /// NOLINT(cppcoreguidelines-no-malloc)
    {
        if (!data)
            abort();
    }

    ~ExactBuffer() { free(data); } /// NOLINT(cppcoreguidelines-no-malloc)

    ExactBuffer(const ExactBuffer &) = delete;
    ExactBuffer & operator=(const ExactBuffer &) = delete;
};

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    /// The first bytes: how many times the input is repeated to make the data (so that there are far matches
    /// and data longer than the reach of an offset), and how many bytes are changed between the repeats.
    if (size < 4)
        return 0;

    const size_t repeats = 1 + (static_cast<size_t>(data[0]) | (static_cast<size_t>(data[1] & 0x03) << 8));
    const size_t changes = data[2] % 8;
    const UInt8 change = data[3];
    data += 4;
    size -= 4;

    const size_t max_data_size = 4 << 20;
    const size_t data_size = std::min(size * repeats, max_data_size);

    const ExactBuffer source(data_size);
    for (size_t pos = 0; pos < data_size; pos += size)
    {
        const size_t piece = std::min(size, data_size - pos);
        memcpy(source.data + pos, data, piece);
        /// Every repeat differs from the previous one in a few bytes.
        for (size_t i = 0; i < changes && piece; ++i)
            source.data[pos + (pos / size * 31 + i * 7 + change) % piece] ^= static_cast<UInt8>(change + pos / size + i);
    }

    const size_t bound = LZ4::compressBound(data_size);
    const ExactBuffer block(bound);
    const size_t block_size = LZ4::compress(reinterpret_cast<const char *>(source.data), data_size, reinterpret_cast<char *>(block.data));

    /// The largest size of a block of the format.
    if (block_size == 0 || block_size > data_size + data_size / 255 + 16)
        abort();

    {
        const ExactBuffer restored(data_size);
        const int res = LZ4_decompress_safe(
            reinterpret_cast<const char *>(block.data), reinterpret_cast<char *>(restored.data),
            static_cast<int>(block_size), static_cast<int>(data_size));
        if (res != static_cast<int>(data_size) || (data_size && memcmp(restored.data, source.data, data_size) != 0))
            abort();
    }

    {
        /// This decoder needs the padding after both buffers.
        const ExactBuffer padded_block(block_size + LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER);
        memcpy(padded_block.data, block.data, block_size);
        memset(padded_block.data + block_size, 0xEE, LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER);
        const ExactBuffer restored(data_size + LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER);
        const bool ok = LZ4::decompress(
            reinterpret_cast<const char *>(padded_block.data), reinterpret_cast<char *>(restored.data), block_size, data_size);
        if (!ok || (data_size && memcmp(restored.data, source.data, data_size) != 0))
            abort();
    }

    return 0;
}
