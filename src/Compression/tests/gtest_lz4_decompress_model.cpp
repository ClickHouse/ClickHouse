#include <Compression/LZ4_decompress_faster.h>

#include <base/types.h>

#include <pcg_random.hpp>

#include <gtest/gtest.h>

#include <algorithm>
#include <cstring>
#include <string>
#include <vector>

#include <sys/mman.h>
#include <unistd.h>

/** `LZ4::decompress` against a model: a decoder that follows the description of the format byte by byte.
  *
  * The decoder copies in pieces of 16 bytes, decides about a block by a few comparisons and reads the token
  * of the next sequence in advance, so what is tested is every boundary of it: 14 and 15 in a token,
  * the pieces of 16 bytes, the 64 bytes that are copied before the check of a length, the offsets around 16 and 32,
  * the lengths of several bytes, and the end of both buffers at every one of these places.
  *
  * Both buffers end `ADDITIONAL_BYTES_AT_END_OF_BUFFER` bytes before a page without access, so a read or a write
  * after what the decoder is allowed to touch is a segmentation fault. The padding of the source is filled
  * in different ways: it is not data, so the result must not depend on it.
  */

namespace
{

using Bytes = std::vector<UInt8>;

/// The verdict and the data as they are defined for `LZ4::decompress`:
/// exactly `dest_size` bytes, no zero offset, no match from before the output, nothing after the end of the block is data,
/// a block does not end with a match, and what is left in the block after the literals that complete the output is not looked at.
bool modelDecode(const UInt8 * source, size_t source_size, size_t dest_size, Bytes & out)
{
    out.clear();
    if (dest_size == 0)
        return true;
    size_t pos = 0;
    while (true)
    {
        if (pos >= source_size)
            return false;
        const unsigned token = source[pos];
        ++pos;
        size_t literals = token >> 4;
        if (literals == 15)
        {
            unsigned byte = 0;
            do
            {
                if (pos >= source_size)
                    return false;
                byte = source[pos];
                ++pos;
                literals += byte;
            } while (byte == 255);
        }
        if (literals > source_size - pos || literals > dest_size - out.size())
            return false;
        out.insert(out.end(), source + pos, source + pos + literals);
        pos += literals;
        if (out.size() == dest_size)
            return true;
        /// The offset and one more byte: a block does not end with a match.
        if (source_size - pos < 3)
            return false;
        const size_t offset = source[pos] | (static_cast<size_t>(source[pos + 1]) << 8);
        pos += 2;
        if (offset == 0 || offset > out.size())
            return false;
        size_t match = token & 15;
        if (match == 15)
        {
            unsigned byte = 0;
            do
            {
                if (pos >= source_size)
                    return false;
                byte = source[pos];
                ++pos;
                match += byte;
            } while (byte == 255);
        }
        match += 4;
        if (match > dest_size - out.size())
            return false;
        for (size_t i = 0; i < match; ++i)
        {
            const UInt8 byte = out[out.size() - offset];
            out.push_back(byte);
        }
    }
}

/// Memory between two pages without access.
struct GuardedMemory
{
    UInt8 * base = nullptr;
    size_t mapped = 0;
    size_t page = 0;

    explicit GuardedMemory(size_t max_size)
    {
        page = static_cast<size_t>(sysconf(_SC_PAGESIZE));
        mapped = (max_size + page - 1) / page * page + 2 * page;
        void * res = mmap(nullptr, mapped, PROT_READ | PROT_WRITE, MAP_PRIVATE | MAP_ANONYMOUS, -1, 0);
        EXPECT_NE(res, MAP_FAILED);
        base = static_cast<UInt8 *>(res);
        EXPECT_EQ(mprotect(base, page, PROT_NONE), 0);
        EXPECT_EQ(mprotect(base + mapped - page, page, PROT_NONE), 0);
    }

    ~GuardedMemory() { munmap(base, mapped); }

    GuardedMemory(const GuardedMemory &) = delete;
    GuardedMemory & operator=(const GuardedMemory &) = delete;

    /// A buffer of `size` bytes whose end is the page without access.
    [[nodiscard]] UInt8 * endingAtGuard(size_t size) const { return base + mapped - page - size; }
    /// A buffer that starts right after the page without access.
    [[nodiscard]] UInt8 * startingAfterGuard() const { return base + page; }
};

void appendLength(Bytes & block, size_t length)
{
    while (length >= 255)
    {
        block.push_back(255);
        length -= 255;
    }
    block.push_back(static_cast<UInt8>(length));
}

/// A sequence of random literals and a match; `match == 0` is for the last sequence of a block.
void appendSequence(Bytes & block, size_t literals, size_t match, size_t offset, pcg64 & rng)
{
    block.push_back(static_cast<UInt8>((std::min<size_t>(literals, 15) << 4) | (match ? std::min<size_t>(match - 4, 15) : 0)));
    if (literals >= 15)
        appendLength(block, literals - 15);
    for (size_t i = 0; i < literals; ++i)
        block.push_back(static_cast<UInt8>(rng()));
    if (!match)
        return;
    block.push_back(static_cast<UInt8>(offset));
    block.push_back(static_cast<UInt8>(offset >> 8));
    if (match >= 19)
        appendLength(block, match - 19);
}

struct ModelCheck
{
    static constexpr size_t max_size = 4 << 20;
    static constexpr size_t padding = LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER;

    GuardedMemory source_memory{max_size + padding};
    GuardedMemory dest_memory{max_size + padding};
    Bytes expected;
    pcg64 rng{7};
    size_t cases = 0;
    size_t accepted = 0;
    size_t errors = 0;

    /// The first `source_size` bytes of `block` as a block for `dest_size` bytes.
    void check(const Bytes & block, size_t source_size, size_t dest_size, const std::string & what)
    {
        ASSERT_LE(source_size, max_size);
        ASSERT_LE(dest_size, max_size);
        const bool model_ok = modelDecode(block.data(), source_size, dest_size, expected);
        ++cases;
        accepted += model_ok;

        /// The padding of the source is filled in three ways,
        /// and the destination is once right after a page without access: a match must not read before it.
        for (int variant = 0; variant < 3; ++variant)
        {
            UInt8 * source = source_memory.endingAtGuard(source_size + padding);
            if (source_size)
                memcpy(source, block.data(), source_size);
            for (size_t i = 0; i < padding; ++i)
                source[source_size + i] = variant == 0 ? 0 : variant == 1 ? 0xFF : static_cast<UInt8>(rng());
            UInt8 * dest = variant == 2 ? dest_memory.startingAfterGuard() : dest_memory.endingAtGuard(dest_size + padding);
            memset(dest, 0xA5, dest_size + padding);

            const bool ok = LZ4::decompress(reinterpret_cast<const char *>(source), reinterpret_cast<char *>(dest), source_size, dest_size);
            if (ok == model_ok && (!ok || dest_size == 0 || memcmp(dest, expected.data(), dest_size) == 0))
                continue;

            ++errors;
            if (errors <= 10)
                ADD_FAILURE() << what << ": source " << source_size << ", destination " << dest_size << ", variant " << variant
                    << ": `LZ4::decompress` says " << ok << ", the model says " << model_ok
                    << (ok == model_ok ? ", the data differs" : "");
        }
    }
};

}

/// [preamble literals, the match under test] [the literals under test, a short match] [5 literals].
/// For a part of the combinations also: every cut of the source, other sizes of the destination, a byte after the end,
/// a zero offset, an offset one byte before the start of the output.
TEST(LZ4DecompressModel, CombinationsOfLengthsAndOffsets)
{
    /// The values around every boundary: 14/15 in the token, the pieces of 16 bytes, the copies without a check
    /// of 64 bytes, one and two more bytes of a length.
    const std::vector<size_t> literal_lengths = {0, 1, 2, 3, 7, 8, 13, 14, 15, 16, 17, 18, 31, 32, 33, 47, 48, 49, 63, 64, 65, 79, 80, 81, 95, 96, 97,
        269, 270, 271, 524, 525, 526};
    const std::vector<size_t> match_lengths = {4, 5, 8, 12, 15, 16, 17, 18, 19, 20, 31, 32, 33, 34, 35, 36, 47, 48, 49, 50, 51, 63, 64, 65, 66, 67, 68,
        79, 80, 81, 95, 96, 97, 273, 274, 275, 528, 529, 530};
    std::vector<size_t> offsets;
    for (size_t offset = 1; offset <= 34; ++offset)
        offsets.push_back(offset);
    for (size_t offset : {47, 48, 49, 63, 64, 65, 66, 127, 128, 129, 255, 256, 257, 1000})
        offsets.push_back(offset);

    ModelCheck m;
    pcg64 rng(1);
    Bytes block;
    size_t combination = 0;
    for (size_t literals : literal_lengths)
    {
        for (size_t match : match_lengths)
        {
            for (size_t offset : offsets)
            {
                ++combination;
                /// The preamble is `offset` bytes or a little more: so the largest valid offset is also tested.
                const size_t preamble = offset + (combination % 3 == 0 ? 0 : combination % 40);
                block.clear();
                appendSequence(block, preamble, match, offset, rng);
                const size_t first_offset_pos = block.size() - 2 - (match >= 19 ? (match - 19) / 255 + 1 : 0);
                appendSequence(block, literals, 5, 1 + combination % 3, rng);
                appendSequence(block, 5, 0, 0, rng);
                const size_t size = preamble + match + literals + 5 + 5;
                const std::string what = "literals " + std::to_string(literals) + ", match " + std::to_string(match) + ", offset " + std::to_string(offset);
                m.check(block, block.size(), size, what);

                if (combination % 37 != 0)
                    continue;

                for (size_t n = 0; n < block.size(); ++n)
                    m.check(block, n, size, what);
                for (size_t delta = 1; delta <= 20; ++delta)
                {
                    m.check(block, block.size(), size + delta, what);
                    if (size >= delta)
                        m.check(block, block.size(), size - delta, what);
                }
                /// The destination ends inside or right after the match under test.
                for (size_t delta = 0; delta <= 20 && delta <= match; ++delta)
                    m.check(block, block.size(), preamble + match - delta, what);
                /// A byte is left after the last literals.
                block.push_back(0);
                m.check(block, block.size(), size, what);
                block.pop_back();

                const UInt8 saved_low = block[first_offset_pos];
                const UInt8 saved_high = block[first_offset_pos + 1];
                block[first_offset_pos] = 0;
                block[first_offset_pos + 1] = 0;
                m.check(block, block.size(), size, what);
                block[first_offset_pos] = static_cast<UInt8>(preamble + 1);
                block[first_offset_pos + 1] = static_cast<UInt8>((preamble + 1) >> 8);
                m.check(block, block.size(), size, what);
                block[first_offset_pos] = static_cast<UInt8>(preamble);
                block[first_offset_pos + 1] = static_cast<UInt8>(preamble >> 8);
                m.check(block, block.size(), size, what);
                block[first_offset_pos] = saved_low;
                block[first_offset_pos + 1] = saved_high;
            }
        }
    }
    EXPECT_EQ(m.errors, 0u) << "of " << m.cases << " cases";
    /// The cases are of both kinds.
    EXPECT_GT(m.accepted, m.cases / 100);
    EXPECT_LT(m.accepted, m.cases);
}

/// A block that ends with a match, with and without a token after it; a match that is too long by 1 to 20 bytes,
/// followed by a token with literals, by a token without literals, by a long run of literals, by nothing.
TEST(LZ4DecompressModel, EndOfBlockAfterMatch)
{
    ModelCheck m;
    pcg64 rng(2);
    Bytes block;
    for (size_t match : {4, 5, 12, 15, 16, 17, 18, 19, 20, 32, 33, 64, 65, 300})
    {
        for (size_t offset : {1, 2, 7, 8, 15, 16, 17, 31, 32, 33, 64})
        {
            for (int tail = 0; tail < 5; ++tail)
            {
                block.clear();
                appendSequence(block, 70, match, offset, rng);
                if (tail == 1)
                    block.push_back(0x00);
                if (tail == 2)
                    block.push_back(0x07);
                if (tail == 3)
                    appendSequence(block, 3, 0, 0, rng);
                if (tail == 4)
                    appendSequence(block, 40, 0, 0, rng);
                const std::string what = "match " + std::to_string(match) + ", offset " + std::to_string(offset) + ", tail " + std::to_string(tail);
                for (size_t over = 0; over <= 20; ++over)
                {
                    if (70 + match >= over)
                        m.check(block, block.size(), 70 + match - over, what);
                    m.check(block, block.size(), 70 + match + over, what);
                }
            }
        }
    }
    EXPECT_EQ(m.errors, 0u) << "of " << m.cases << " cases";
}

/// Many bytes of 255 in a length, with and without the last byte; long literals and long matches.
TEST(LZ4DecompressModel, LongLengths)
{
    ModelCheck m;
    pcg64 rng(3);
    Bytes block;
    for (size_t length : {15 + 255, 15 + 255 + 1, 15 + 2 * 255 - 1, 15 + 2 * 255, 15 + 3 * 255, 15 + 20 * 255, 15 + 20 * 255 + 254, 100000, 1 << 20})
    {
        for (size_t offset : {1, 3, 8, 15, 16, 17, 31, 32, 33, 63, 64, 65, 300})
        {
            if (length > 200000 && offset != 1 && offset != 15 && offset != 31 && offset != 33 && offset != 300)
                continue;
            block.clear();
            appendSequence(block, length, length + 4, offset, rng);
            appendSequence(block, length + 1, 0, 0, rng);
            const size_t size = 3 * length + 5;
            const std::string what = "length " + std::to_string(length) + ", offset " + std::to_string(offset);
            m.check(block, block.size(), size, what);
            m.check(block, block.size(), size - 1, what);
            m.check(block, block.size(), size + 1, what);
            m.check(block, block.size() - 1, size, what);
            /// Cut inside the bytes of the lengths.
            for (size_t n = 0; n < std::min<size_t>(block.size(), 30); ++n)
                m.check(block, n, size, what);
            const size_t match_length_pos = 1 + (length - 15) / 255 + 1 + length + 2;
            for (size_t n = match_length_pos; n < std::min<size_t>(block.size(), match_length_pos + 30); ++n)
                m.check(block, n, size, what);
        }
    }
    EXPECT_EQ(m.errors, 0u) << "of " << m.cases << " cases";
}

/// Everything of one, two and three bytes for the small sizes of the destination.
TEST(LZ4DecompressModel, TinyBlocks)
{
    ModelCheck m;
    Bytes block(3, 0);
    for (size_t dest_size = 0; dest_size <= 3; ++dest_size)
    {
        m.check(block, 0, dest_size, "tiny");
        for (unsigned a = 0; a < 256; ++a)
        {
            block[0] = static_cast<UInt8>(a);
            m.check(block, 1, dest_size, "tiny");
            for (unsigned b = 0; b < 256; b += 5)
            {
                block[1] = static_cast<UInt8>(b);
                m.check(block, 2, dest_size, "tiny");
                for (unsigned c = 0; c < 256; c += 17)
                {
                    block[2] = static_cast<UInt8>(c);
                    m.check(block, 3, dest_size, "tiny");
                }
            }
        }
    }
    EXPECT_EQ(m.errors, 0u) << "of " << m.cases << " cases";
}

/// Random blocks of random sequences with the lengths from the boundaries, and then damage.
TEST(LZ4DecompressModel, RandomBlocksWithDamage)
{
    const std::vector<size_t> some_literals = {0, 0, 0, 0, 1, 2, 3, 5, 7, 8, 13, 14, 15, 16, 17, 30, 31, 32, 33, 48, 63, 64, 65, 100, 270, 271, 600};
    const std::vector<size_t> some_matches = {4, 4, 5, 6, 7, 8, 9, 12, 15, 16, 17, 18, 19, 20, 24, 31, 32, 33, 40, 48, 63, 64, 65, 66, 100, 273, 274, 275, 700};

    ModelCheck m;
    pcg64 rng(4);
    Bytes block;
    for (size_t round = 0; round < 30000; ++round)
    {
        block.clear();
        size_t produced = 0;
        const size_t num_sequences = 1 + rng() % 30;
        for (size_t i = 0; i < num_sequences; ++i)
        {
            size_t literals = some_literals[rng() % some_literals.size()];
            if (i == 0 && literals == 0)
                literals = 1 + rng() % 20;
            const size_t match = some_matches[rng() % some_matches.size()];
            produced += literals;
            size_t offset = 0;
            switch (rng() % 4)
            {
                case 0: offset = 1 + rng() % 16; break;
                case 1: offset = 1 + rng() % 70; break;
                case 2: offset = produced; break;
                default: offset = 1 + rng() % produced;
            }
            offset = std::min<size_t>({offset, produced, 65535});
            appendSequence(block, literals, match, offset, rng);
            produced += match;
        }
        const size_t last = some_literals[rng() % some_literals.size()];
        appendSequence(block, last, 0, 0, rng);
        produced += last;

        size_t source_size = block.size();
        size_t dest_size = produced;
        const size_t pos = rng() % block.size();
        switch (rng() % 10)
        {
            case 0: block[pos] ^= static_cast<UInt8>(1 << (rng() % 8)); break;
            case 1: block[pos] = static_cast<UInt8>(rng()); break;
            case 2: block[pos] = 0xFF; break;
            case 3: block[pos] = 0; break;
            case 4: source_size = pos; break;
            case 5: dest_size = produced - std::min<size_t>(produced, 1 + rng() % 20); break;
            case 6: dest_size = produced + 1 + rng() % 20; break;
            case 7: block.push_back(static_cast<UInt8>(rng())); source_size = block.size(); break;
            default: break;
        }
        m.check(block, source_size, dest_size, "random");
    }
    EXPECT_EQ(m.errors, 0u) << "of " << m.cases << " cases";
    EXPECT_GT(m.accepted, m.cases / 10);
    EXPECT_LT(m.accepted, m.cases);
}

/// What the decoder accepts although a compressor does not make it, and although the lz4 library rejects it:
/// bytes in the block after the literals that complete the output. The decoder that was here before accepted it as well,
/// so the data that was read once remains readable.
TEST(LZ4DecompressModel, BytesLeftAfterTheEndAreNotLookedAt)
{
    ModelCheck m;
    pcg64 rng(5);
    Bytes block;
    appendSequence(block, 20, 30, 7, rng);
    appendSequence(block, 9, 0, 0, rng);
    const size_t block_size = block.size();
    const size_t size = 20 + 30 + 9;

    Bytes data;
    ASSERT_TRUE(modelDecode(block.data(), block_size, size, data));

    for (size_t extra : {1, 2, 3, 9, 40})
    {
        for (int fill : {0x00, 0xFF, 0x10})
        {
            block.resize(block_size);
            block.resize(block_size + extra, static_cast<UInt8>(fill));

            Bytes source(block);
            source.resize(source.size() + LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER, 0xEE);
            Bytes restored(size + LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER);
            ASSERT_TRUE(LZ4::decompress(reinterpret_cast<const char *>(source.data()), reinterpret_cast<char *>(restored.data()), block.size(), size));
            restored.resize(size);
            ASSERT_EQ(restored, data);

            m.check(block, block.size(), size, "bytes left");
        }
    }
    EXPECT_EQ(m.errors, 0u);
}
