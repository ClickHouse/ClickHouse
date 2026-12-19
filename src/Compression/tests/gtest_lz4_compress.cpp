#include <Compression/LZ4_compress_faster.h>
#include <Compression/LZ4_decompress_faster.h>

#include <base/types.h>
#include <base/unaligned.h>

#include <lz4.h>
#include <pcg_random.hpp>

#include <gtest/gtest.h>

#include <algorithm>
#include <cstring>
#include <string>
#include <vector>

#include <sys/mman.h>
#include <unistd.h>

/** Tests of `LZ4::compress`, the compressor of the `LZ4` codec.
  *
  * Its blocks must be read by every decoder of the format, so they are checked against the specification
  * (and not only decoded): the offsets, the lengths, the rules for the end of a block, and the largest size.
  * The data is restored by the lz4 library and by `LZ4::decompress`.
  */

namespace
{

using Bytes = std::vector<UInt8>;

/// Checks the block by the specification of the format and returns an error, or an empty string.
std::string checkBlock(const UInt8 * block, size_t block_size, size_t data_size)
{
    const UInt8 * pos = block;
    const UInt8 * const end = block + block_size;
    size_t produced = 0;
    size_t last_match_start = 0;
    size_t last_match_end = 0;
    bool has_match = false;

    while (true)
    {
        if (pos >= end)
            return "no token";
        const unsigned token = *pos;
        ++pos;
        size_t literals = token >> 4;
        if (literals == 15)
        {
            unsigned byte = 0;
            do
            {
                if (pos >= end)
                    return "truncated literal length";
                byte = *pos;
                ++pos;
                literals += byte;
            } while (byte == 255);
        }
        if (literals > static_cast<size_t>(end - pos))
            return "literals past the end of the block";
        pos += literals;
        produced += literals;
        if (pos == end)
        {
            if (token & 15)
                return "the last token has a match length";
            break;
        }
        if (end - pos < 2)
            return "truncated offset";
        const size_t offset = static_cast<size_t>(pos[0]) | (static_cast<size_t>(pos[1]) << 8);
        pos += 2;
        if (offset == 0)
            return "zero offset";
        if (offset > produced)
            return "offset before the start of the data";
        size_t match = token & 15;
        if (match == 15)
        {
            unsigned byte = 0;
            do
            {
                if (pos >= end)
                    return "truncated match length";
                byte = *pos;
                ++pos;
                match += byte;
            } while (byte == 255);
        }
        match += 4;
        has_match = true;
        last_match_start = produced;
        produced += match;
        last_match_end = produced;
        if (produced > data_size)
            return "more data than expected";
    }

    if (produced != data_size)
        return "wrong size of the data";
    if (has_match)
    {
        if (data_size < 13)
            return "a match in a block of less than 13 bytes";
        if (last_match_start + 12 > data_size)
            return "the last match starts less than 12 bytes before the end";
        if (last_match_end + 5 > data_size)
            return "the last 5 bytes are not literals";
    }
    return {};
}

/// Compresses, checks the block, and restores the data with both decoders.
/// Returns the size of the block.
size_t roundTrip(const UInt8 * data, size_t size, const std::string & what)
{
    const size_t bound = LZ4::compressBound(size);
    Bytes block(bound, 0x5A);
    const size_t block_size = LZ4::compress(reinterpret_cast<const char *>(data), size, reinterpret_cast<char *>(block.data()));

    EXPECT_GE(block_size, 1u) << what;
    /// The largest size of a block of the format: the readers of older versions allocate by it.
    EXPECT_LE(block_size, static_cast<size_t>(LZ4_COMPRESSBOUND(size))) << what;
    EXPECT_LE(block_size + LZ4::COMPRESS_OUTPUT_MARGIN, bound) << what;

    const std::string error = checkBlock(block.data(), block_size, size);
    EXPECT_EQ(error, "") << what;
    if (!error.empty())
        return block_size;

    {
        Bytes restored(size + 1);
        const int res = LZ4_decompress_safe(
            reinterpret_cast<const char *>(block.data()), reinterpret_cast<char *>(restored.data()),
            static_cast<int>(block_size), static_cast<int>(size));
        EXPECT_EQ(res, static_cast<int>(size)) << what;
        EXPECT_TRUE(size == 0 || memcmp(restored.data(), data, size) == 0) << what << ": the library restored other data";
    }

    {
        Bytes source(block_size + LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER, 0xEE);
        memcpy(source.data(), block.data(), block_size);
        Bytes restored(size + LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER, 0xCD);
        const bool ok = LZ4::decompress(
            reinterpret_cast<const char *>(source.data()), reinterpret_cast<char *>(restored.data()), block_size, size);
        EXPECT_TRUE(ok) << what;
        EXPECT_TRUE(size == 0 || memcmp(restored.data(), data, size) == 0) << what << ": `LZ4::decompress` restored other data";
    }

    return block_size;
}

constexpr int NUM_KINDS = 11;

void fill(UInt8 * data, size_t size, int kind, pcg64 & rng)
{
    switch (kind)
    {
        case 0: /// Zeros.
            memset(data, 0, size);
            break;
        case 1: /// Random bytes.
            for (size_t i = 0; i < size; ++i)
                data[i] = static_cast<UInt8>(rng());
            break;
        case 2: /// A short period.
        {
            const size_t period = 1 + rng() % 20;
            for (size_t i = 0; i < size; ++i)
                data[i] = static_cast<UInt8>(i < period ? rng() : data[i - period]);
            break;
        }
        case 3: /// A small alphabet.
            for (size_t i = 0; i < size; ++i)
                data[i] = static_cast<UInt8>('a' + rng() % 3);
            break;
        case 4: /// Words from a dictionary.
        {
            UInt8 words[16][12];
            size_t lengths[16];
            for (size_t w = 0; w < 16; ++w)
            {
                lengths[w] = 3 + rng() % 9;
                for (size_t j = 0; j < lengths[w]; ++j)
                    words[w][j] = static_cast<UInt8>('a' + rng() % 26);
            }
            size_t i = 0;
            while (i < size)
            {
                const size_t w = rng() % 16;
                const size_t n = std::min(lengths[w], size - i);
                memcpy(data + i, words[w], n);
                i += n;
            }
            break;
        }
        case 5: /// Numbers of four bytes that grow.
            for (size_t i = 0; i < size; ++i)
                data[i] = static_cast<UInt8>((i % 4 == 0) ? (i / 4) : (i % 4 == 1) ? (i / 1024) : 0);
            break;
        case 6: /// Long runs with random bytes between them.
        {
            size_t i = 0;
            while (i < size)
            {
                const size_t run = std::min<size_t>(size - i, 1 + rng() % 600);
                memset(data + i, static_cast<int>(rng() % 4), run);
                i += run;
                if (i < size)
                {
                    data[i] = static_cast<UInt8>(rng());
                    ++i;
                }
            }
            break;
        }
        case 7: /// Random bytes with repeats from far, also from further than an offset can reach.
        {
            size_t i = 0;
            while (i < size)
            {
                if (i > 100 && rng() % 2)
                {
                    const size_t back = 1 + rng() % std::min<size_t>(i, 70000);
                    const size_t n = std::min<size_t>(size - i, 4 + rng() % 300);
                    for (size_t j = 0; j < n; ++j)
                        data[i + j] = data[i + j - back];
                    i += n;
                }
                else
                {
                    const size_t n = std::min<size_t>(size - i, 1 + rng() % 40);
                    for (size_t j = 0; j < n; ++j)
                        data[i + j] = static_cast<UInt8>(rng());
                    i += n;
                }
            }
            break;
        }
        case 8: /// Matches of exactly four to eight bytes between random bytes.
        {
            size_t i = 0;
            while (i < size)
            {
                const size_t n = std::min<size_t>(size - i, 1 + rng() % 6);
                for (size_t j = 0; j < n; ++j)
                    data[i + j] = static_cast<UInt8>(rng());
                i += n;
                if (i > 16 && i < size)
                {
                    const size_t back = 1 + rng() % std::min<size_t>(i, 300);
                    const size_t m = std::min<size_t>(size - i, 4 + rng() % 5);
                    for (size_t j = 0; j < m; ++j)
                        data[i + j] = data[i + j - back];
                    i += m;
                }
            }
            break;
        }
        case 9: /// Numbers of eight bytes: a counter, or numbers whose one to three low bytes are random.
        {
            const size_t random_bytes = rng() % 4;
            UInt64 value = rng();
            for (size_t i = 0; i < size; i += 8)
            {
                if (random_bytes)
                {
                    const UInt64 mask = (UInt64(1) << (8 * random_bytes)) - 1;
                    value = (value & ~mask) | (rng() & mask);
                }
                else
                    value += 1 + rng() % 3;
                for (size_t j = 0; j < 8 && i + j < size; ++j)
                    data[i + j] = static_cast<UInt8>(value >> (8 * j));
            }
            break;
        }
        default: /// The same byte with rare changes.
            memset(data, 'x', size);
            for (size_t i = 0; i < size; i += 1 + rng() % 500)
                data[i] = static_cast<UInt8>(rng());
    }
}

std::vector<size_t> interestingSizes()
{
    std::vector<size_t> sizes;
    for (size_t size = 0; size <= 300; ++size)
        sizes.push_back(size);
    for (size_t center : {size_t(1) << 9, size_t(1) << 10, size_t(1) << 11, size_t(1) << 12, size_t(1) << 13, size_t(1) << 14,
             size_t(1) << 15, size_t(1) << 16, size_t(1) << 17, size_t(1) << 18})
        for (size_t delta = 0; delta <= 34; ++delta)
            sizes.push_back(center - 17 + delta);
    for (size_t size : {size_t(65535) + 11, size_t(65535) + 12, size_t(65535) + 13, size_t(65535) + 14, (size_t(1) << 20) + 3})
        sizes.push_back(size);
    return sizes;
}

/// Memory that ends at a page without access.
struct GuardedMemory
{
    UInt8 * base = nullptr;
    size_t mapped = 0;
    size_t page = 0;

    explicit GuardedMemory(size_t max_size)
    {
        page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
        mapped = (max_size + page - 1) / page * page + page;
        void * res = mmap(nullptr, mapped, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        EXPECT_NE(res, MAP_FAILED);
        base = static_cast<UInt8 *>(res);
        EXPECT_EQ(mprotect(base + mapped - page, page, PROT_NONE), 0);
    }

    ~GuardedMemory() { munmap(base, mapped); }

    GuardedMemory(const GuardedMemory &) = delete;
    GuardedMemory & operator=(const GuardedMemory &) = delete;

    /// A buffer of `size` bytes whose end is the page without access.
    [[nodiscard]] UInt8 * endingAtGuard(size_t size) const { return base + mapped - page - size; }
};

}

TEST(LZ4Compress, RoundTripOfEveryKindAndSize)
{
    pcg64 rng(1);
    const auto sizes = interestingSizes();
    Bytes data((size_t(1) << 20) + 64);
    for (int kind = 0; kind < NUM_KINDS; ++kind)
    {
        for (size_t size : sizes)
        {
            fill(data.data(), size, kind, rng);
            roundTrip(data.data(), size, "kind " + std::to_string(kind) + ", size " + std::to_string(size));
            if (::testing::Test::HasFailure())
                return;
        }
    }
}

/// The compressor is not promised any byte after the data, and has `compressBound` bytes for the block.
TEST(LZ4Compress, DoesNotTouchMemoryOutsideOfTheBuffers)
{
    pcg64 rng(2);
    constexpr size_t max_size = 70000;
    const GuardedMemory source_memory(max_size);
    const GuardedMemory block_memory(LZ4::compressBound(max_size));
    Bytes data(max_size);

    std::vector<size_t> sizes;
    for (size_t size = 0; size <= 200; ++size)
        sizes.push_back(size);
    for (size_t size : {size_t(1000), size_t(4095), size_t(4096), size_t(4097), size_t(65535), size_t(65536), size_t(65537), max_size})
        sizes.push_back(size);

    for (int kind = 0; kind < NUM_KINDS; ++kind)
    {
        for (size_t size : sizes)
        {
            fill(data.data(), size, kind, rng);
            UInt8 * source = source_memory.endingAtGuard(size);
            memcpy(source, data.data(), size);
            const size_t bound = LZ4::compressBound(size);
            UInt8 * block = block_memory.endingAtGuard(bound);
            const size_t block_size = LZ4::compress(reinterpret_cast<const char *>(source), size, reinterpret_cast<char *>(block));
            ASSERT_EQ(checkBlock(block, block_size, size), "") << "kind " << kind << ", size " << size;

            Bytes restored(size + 1);
            ASSERT_EQ(
                LZ4_decompress_safe(
                    reinterpret_cast<const char *>(block), reinterpret_cast<char *>(restored.data()),
                    static_cast<int>(block_size), static_cast<int>(size)),
                static_cast<int>(size));
            ASSERT_TRUE(size == 0 || memcmp(restored.data(), data.data(), size) == 0) << "kind " << kind << ", size " << size;
        }
    }
}

TEST(LZ4Compress, EmptyAndTinyData)
{
    /// No data is one token without literals, as with the library.
    {
        char block[64];
        memset(block, 0x5A, sizeof(block));
        ASSERT_GE(sizeof(block), LZ4::compressBound(0));
        ASSERT_EQ(LZ4::compress(nullptr, 0, block), 1u);
        ASSERT_EQ(block[0], 0);
    }

    /// Less than 13 bytes cannot have a match: the block is one byte longer than the data.
    for (size_t size = 1; size < 13; ++size)
    {
        const Bytes data(size, 'a');
        ASSERT_EQ(roundTrip(data.data(), size, "tiny"), size + 1);
    }
}

/// An offset is at most 65535: a repeat at a distance of 65536 or more cannot be a match.
/// The compressor keeps the positions of the last 48 KiB at least (it forgets the older ones from time to time,
/// to have the positions in 16 bits), so a repeat at a distance up to that is found,
/// and a repeat between that and 65535 is found or not.
TEST(LZ4Compress, LargestOffset)
{
    pcg64 rng(3);
    constexpr size_t repeat_size = 500;
    constexpr size_t tail_size = 100;
    for (size_t distance : {size_t(1000), size_t(20000), size_t(40000), size_t(49152), size_t(60000), size_t(65533), size_t(65534), size_t(65535),
             size_t(65536), size_t(65537), size_t(131071), size_t(131072)})
    {
        /// Random bytes, zeros up to `distance` (a run is one long match, so it does not push the random bytes
        /// out of the table of the compressor), the same random bytes again, and other random bytes.
        Bytes data(distance + repeat_size + tail_size);
        for (size_t i = 0; i < repeat_size; ++i)
            data[i] = static_cast<UInt8>(1 + rng() % 255);
        memcpy(data.data() + distance, data.data(), repeat_size);
        for (size_t i = distance + repeat_size; i < data.size(); ++i)
            data[i] = static_cast<UInt8>(1 + rng() % 255);

        const size_t block_size = roundTrip(data.data(), data.size(), "distance " + std::to_string(distance));
        if (distance <= 40000)
            ASSERT_LT(block_size, repeat_size + tail_size + repeat_size / 2) << "the repeat at the distance " << distance << " was not found";
        else if (distance > 65535)
            ASSERT_GT(block_size, 2 * repeat_size + tail_size) << "a match at the distance " << distance;
    }
}

/// Data that is much longer than the reach of an offset, so that the positions in the table of the compressor wrap around.
TEST(LZ4Compress, LongData)
{
    pcg64 rng(4);
    Bytes data(5 << 20);
    for (int kind : {4, 6, 7, 8})
    {
        fill(data.data(), data.size(), kind, rng);
        roundTrip(data.data(), data.size(), "long data of kind " + std::to_string(kind));
    }

    /// The same content at every multiple of 64 KiB, where the lower 16 bits of the positions are equal.
    for (auto & byte : data)
        byte = static_cast<UInt8>(rng());
    for (size_t pos = 65536; pos + 100 < data.size(); pos += 65536)
        memcpy(data.data() + pos, data.data(), 100);
    roundTrip(data.data(), data.size(), "repeats at multiples of 64 KiB");

    /// Long runs: lengths that take many bytes.
    memset(data.data(), 0, data.size());
    ASSERT_LT(roundTrip(data.data(), data.size(), "zeros"), data.size() / 200);
}

TEST(LZ4Compress, RandomDataDoesNotGrowAboveTheBound)
{
    pcg64 rng(5);
    for (size_t size : {size_t(13), size_t(100), size_t(254), size_t(255), size_t(256), size_t(270), size_t(4096), size_t(100000), size_t(1 << 20)})
    {
        Bytes data(size);
        for (auto & byte : data)
            byte = static_cast<UInt8>(rng());
        const size_t block_size = roundTrip(data.data(), size, "random");
        ASSERT_LE(block_size, size + size / 255 + 16);
    }
}

TEST(LZ4Compress, IsDeterministic)
{
    pcg64 rng(6);
    Bytes data(300000);
    for (int kind = 0; kind < NUM_KINDS; ++kind)
    {
        fill(data.data(), data.size(), kind, rng);
        Bytes first(LZ4::compressBound(data.size()), 0x11);
        Bytes second(LZ4::compressBound(data.size()), 0x22);
        const size_t first_size = LZ4::compress(reinterpret_cast<const char *>(data.data()), data.size(), reinterpret_cast<char *>(first.data()));
        /// Other contents of the destination and another alignment of the source.
        Bytes shifted(data.size() + 3);
        memcpy(shifted.data() + 3, data.data(), data.size());
        const size_t second_size = LZ4::compress(reinterpret_cast<const char *>(shifted.data() + 3), data.size(), reinterpret_cast<char *>(second.data()));
        ASSERT_EQ(first_size, second_size) << kind;
        ASSERT_EQ(memcmp(first.data(), second.data(), first_size), 0) << kind;
    }
}

/// Periodic data with runs of equal bytes, as the `T64` codec makes of consecutive numbers: the bits of every 64 numbers,
/// one 64-bit word per bit. A table with one position per hash gives chains of short matches on it
/// (the positions inside the runs hide the ones that continue the period), and the compressor has a remedy for that.
/// Without it the blocks were 1.15 to 1.4 times larger than the ones of the library.
TEST(LZ4Compress, PeriodicDataIsNotMuchLargerThanWithTheLibrary)
{
    constexpr size_t significant_bits = 17;
    /// The first size is for the search of small data, the second one is for the search of large data.
    for (size_t numbers : {size_t(8192), size_t(131072)})
    {
        Bytes data;
        data.reserve(numbers / 64 * significant_bits * 8);
        for (size_t first = 0; first < numbers; first += 64)
        {
            for (size_t bit = 0; bit < significant_bits; ++bit)
            {
                UInt64 word = 0;
                for (size_t i = 0; i < 64; ++i)
                    word |= static_cast<UInt64>(((first + i) >> bit) & 1) << i;
                for (size_t byte = 0; byte < 8; ++byte)
                    data.push_back(static_cast<UInt8>(word >> (8 * byte)));
            }
        }

        const size_t own_size = roundTrip(data.data(), data.size(), "periodic data of " + std::to_string(numbers) + " numbers");

        Bytes block(LZ4_COMPRESSBOUND(data.size()));
        const int library_size = LZ4_compress_default(
            reinterpret_cast<const char *>(data.data()), reinterpret_cast<char *>(block.data()),
            static_cast<int>(data.size()), static_cast<int>(block.size()));
        ASSERT_GT(library_size, 0);

        EXPECT_LE(own_size, static_cast<size_t>(library_size) + static_cast<size_t>(library_size) / 10)
            << numbers << " numbers: " << own_size << " bytes, the library: " << library_size << " bytes";
    }
}

/// Numbers of a fixed width whose low bytes change: every number is a few literals and a match with the previous number,
/// always at the same offset. The compressor has a shortcut for such matches (it takes the address of the candidate
/// from the offset of the previous match when the table gives the same address), and it must stay only a shortcut:
/// a search that prefers the offset of the previous match to what the table gives makes these blocks up to 20% larger.
TEST(LZ4Compress, NumbersOfFixedWidthAreNotLargerThanWithTheLibrary)
{
    pcg64 rng(8);
    for (size_t width : {size_t(8), size_t(16)})
    {
        for (size_t changing : {size_t(0), size_t(1), size_t(2), size_t(3)})
        {
            /// The first size is for the search of small data, the second one is for the search of large data.
            for (size_t numbers : {size_t(4000), size_t(100000)})
            {
                Bytes data(numbers * width);
                Bytes value(width);
                for (auto & byte : value)
                    byte = static_cast<UInt8>(rng());
                for (size_t i = 0; i < numbers; ++i)
                {
                    if (changing == 0)
                    {
                        /// A counter: mostly one byte changes, sometimes two.
                        size_t j = 0;
                        while (j < width)
                        {
                            ++value[j];
                            if (value[j] != 0)
                                break;
                            ++j;
                        }
                    }
                    else
                    {
                        for (size_t j = 0; j < changing; ++j)
                            value[j] = static_cast<UInt8>(rng());
                    }
                    memcpy(data.data() + i * width, value.data(), width);
                }

                const std::string what = "numbers of " + std::to_string(width) + " bytes, " + std::to_string(changing)
                    + " changing, " + std::to_string(numbers) + " numbers";
                const size_t own_size = roundTrip(data.data(), data.size(), what);

                Bytes block(LZ4_COMPRESSBOUND(data.size()));
                const int library_size = LZ4_compress_default(
                    reinterpret_cast<const char *>(data.data()), reinterpret_cast<char *>(block.data()),
                    static_cast<int>(data.size()), static_cast<int>(block.size()));
                ASSERT_GT(library_size, 0);

                EXPECT_LE(own_size, static_cast<size_t>(library_size) + static_cast<size_t>(library_size) / 100)
                    << what << ": " << own_size << " bytes, the library: " << library_size << " bytes";
            }
        }
    }
}

/// Columns whose only matches are five bytes long: strings of five digits with their lengths, numbers of four bytes
/// stored in eight. A search by a hash of six bytes does not find any of them in large data: the strings are then
/// not compressed at all, and the numbers are 1.27 times larger than with the library.
TEST(LZ4Compress, MatchesOfFiveBytesAreFound)
{
    pcg64 rng(9);
    /// The first number of values is for the search of small data, the second one is for the search of large data.
    for (size_t values : {size_t(5000), size_t(200000)})
    {
        Bytes strings;
        for (size_t i = 0; i < values; ++i)
        {
            const std::string text = std::to_string(10000 + i % 90000);
            strings.push_back(static_cast<UInt8>(text.size()));
            strings.insert(strings.end(), text.begin(), text.end());
        }

        Bytes numbers(values * 8);
        for (size_t i = 0; i < values; ++i)
            unalignedStoreLittleEndian<UInt64>(numbers.data() + i * 8, static_cast<UInt32>(rng()));

        for (const Bytes * data : {&strings, &numbers})
        {
            const std::string what = std::string(data == &strings ? "strings of five digits" : "numbers of four bytes in eight")
                + ", " + std::to_string(values) + " values";
            const size_t own_size = roundTrip(data->data(), data->size(), what);

            Bytes block(LZ4_COMPRESSBOUND(data->size()));
            const int library_size = LZ4_compress_default(
                reinterpret_cast<const char *>(data->data()), reinterpret_cast<char *>(block.data()),
                static_cast<int>(data->size()), static_cast<int>(block.size()));
            ASSERT_GT(library_size, 0);

            EXPECT_LE(own_size, static_cast<size_t>(library_size) + static_cast<size_t>(library_size) / 20)
                << what << ": " << own_size << " bytes, the library: " << library_size << " bytes";
            /// And the data is compressed at all.
            EXPECT_LT(own_size, data->size() - data->size() / 5) << what;
        }
    }
}

/// The blocks of the lz4 library are read by `LZ4::decompress`: the data written before this compressor existed.
TEST(LZ4Compress, DecompressorReadsBlocksOfTheLibrary)
{
    pcg64 rng(7);
    Bytes data(200000);
    for (int kind = 0; kind < NUM_KINDS; ++kind)
    {
        for (size_t size : {size_t(0), size_t(1), size_t(12), size_t(13), size_t(100), size_t(5000), size_t(40000), data.size()})
        {
            fill(data.data(), size, kind, rng);
            Bytes block(LZ4_COMPRESSBOUND(size) + LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER, 0xEE);
            const int block_size = LZ4_compress_default(
                reinterpret_cast<const char *>(data.data()), reinterpret_cast<char *>(block.data()),
                static_cast<int>(size), LZ4_COMPRESSBOUND(static_cast<int>(size)));
            ASSERT_GT(block_size, 0);
            Bytes restored(size + LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER, 0xCD);
            ASSERT_TRUE(LZ4::decompress(
                reinterpret_cast<const char *>(block.data()), reinterpret_cast<char *>(restored.data()),
                static_cast<size_t>(block_size), size))
                << "kind " << kind << ", size " << size;
            ASSERT_TRUE(size == 0 || memcmp(restored.data(), data.data(), size) == 0) << "kind " << kind << ", size " << size;
        }
    }
}
