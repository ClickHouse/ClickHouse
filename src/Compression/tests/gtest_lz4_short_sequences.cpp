#include <Compression/LZ4_decompress_faster.h>

#include <lz4.h>
#include <gtest/gtest.h>

#include <algorithm>
#include <vector>

namespace
{

void appendLength(std::vector<char> & block, size_t length)
{
    while (length >= 255)
    {
        block.push_back(static_cast<char>(255));
        length -= 255;
    }
    block.push_back(static_cast<char>(length));
}

void appendSequence(std::vector<char> & block, size_t literals, size_t match_length, unsigned offset)
{
    block.push_back(static_cast<char>((std::min(literals, size_t(15)) << 4) | std::min(match_length - 4, size_t(15))));
    if (literals >= 15)
        appendLength(block, literals - 15);
    for (size_t i = 0; i < literals; ++i)
        block.push_back(static_cast<char>('A' + i % 23));
    block.push_back(static_cast<char>(offset));
    block.push_back(static_cast<char>(offset >> 8));
    if (match_length >= 19)
        appendLength(block, match_length - 19);
}

constexpr size_t prefix_size = 1024 + 8;

std::vector<char> makeBlock(size_t literals, size_t match_length, unsigned offset, size_t trailing = 64)
{
    std::vector<char> block;
    appendSequence(block, 1024, 8, 8);
    appendSequence(block, literals, match_length, offset);
    block.push_back(static_cast<char>(std::min<size_t>(trailing, 15) << 4));
    if (trailing >= 15)
        appendLength(block, trailing - 15);
    block.insert(block.end(), trailing, 'z');
    return block;
}

bool decode(const std::vector<char> & block, size_t source_size, size_t output_size, std::vector<char> & output, ssize_t method = -1)
{
    std::vector<char> source(block);
    source.resize(source.size() + LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER, '\xA5');
    output.assign(output_size + LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER + 32, '\xCD');
    LZ4::PerformanceStatistics statistics{method};
    const bool success = LZ4::decompress(source.data(), output.data(), source_size, output_size, statistics);
    EXPECT_TRUE(std::all_of(
        output.begin() + output_size + LZ4::ADDITIONAL_BYTES_AT_END_OF_BUFFER,
        output.end(),
        [](char value)
        {
            return static_cast<unsigned char>(value) == 0xCD;
        }));
    output.resize(output_size);
    return success;
}

void checkAgainstLibrary(const std::vector<char> & block, size_t output_size, ssize_t method = -1)
{
    std::vector<char> expected(output_size);
    ASSERT_EQ(
        LZ4_decompress_safe(block.data(), expected.data(), static_cast<int>(block.size()), static_cast<int>(output_size)),
        static_cast<int>(output_size));
    std::vector<char> output;
    ASSERT_TRUE(decode(block, block.size(), output_size, output, method));
    EXPECT_EQ(output, expected);
}

}

TEST(LZ4ShortSequences, LiteralMatchPairsAndOverlapBoundaries)
{
    for (size_t literals = 0; literals <= 16; ++literals)
    {
        for (size_t match_length = 4; match_length <= 20; ++match_length)
        {
            for (unsigned offset : {1U, 7U, 8U, 9U, 15U, 16U, 17U, 32U})
            {
                const auto block = makeBlock(literals, match_length, offset);
                const size_t output_size = prefix_size + literals + match_length + 64;
                ASSERT_GE(output_size, size_t(1024));
                ASSERT_LT(output_size, LZ4::MIN_BLOCK_SIZE_TO_CHOOSE_VARIANT);
                ASSERT_GE(block.size(), output_size / 2);
                checkAgainstLibrary(block, output_size);
            }
        }
    }
}

TEST(LZ4ShortSequences, TruncatedPayloadAndOutputMargins)
{
    const auto block = makeBlock(14, 18, 8);
    const size_t output_size = prefix_size + 14 + 18 + 64;
    std::vector<char> output;
    for (size_t source_size = 0; source_size < block.size(); ++source_size)
        EXPECT_FALSE(decode(block, source_size, output_size, output)) << source_size;
    for (size_t remaining : {31, 32})
        EXPECT_FALSE(decode(block, block.size(), prefix_size + remaining, output));
    EXPECT_FALSE(decode(block, block.size(), output_size - 1, output));
    for (unsigned offset : {0U, 65535U})
    {
        const auto invalid = makeBlock(14, 18, offset);
        EXPECT_FALSE(decode(invalid, invalid.size(), output_size, output));
    }
}

TEST(LZ4ShortSequences, WideCopiesAndRepeatingMatches)
{
    /// Force methods 1 and 2 even though these blocks are smaller than 32 KiB.
    for (ssize_t method : {1, 2})
    {
        for (unsigned offset : {1U, 2U, 4U, 8U, 15U, 16U, 17U, 31U, 32U, 33U, 1032U})
        {
            for (size_t literals : {0, 14, 15})
            {
                for (size_t match_length : {4, 18, 19, 32, 33, 63, 64, 65, 96, 97, 257, 273, 274})
                {
                    const auto block = makeBlock(literals, match_length, offset, 288);
                    checkAgainstLibrary(block, prefix_size + literals + match_length + 288, method);
                }
            }
        }
    }
}

TEST(LZ4ShortSequences, WideCopyBounds)
{
    /// A 33-byte match with period one needs only one more byte after the first 32.
    checkAgainstLibrary(makeBlock(0, 33, 1, 5), prefix_size + 33 + 5, 1);

    /// Leave exactly 287 output bytes at the second token. A 257-byte match
    /// needs a fifth pair of copies, whose last 47 bytes land in the padding.
    const auto block = makeBlock(14, 257, 32, 16);
    const size_t output_size = prefix_size + 287;
    checkAgainstLibrary(block, output_size, 2);

    std::vector<char> output;
    for (size_t source_size = block.size() - 20; source_size < block.size(); ++source_size)
        EXPECT_FALSE(decode(block, source_size, output_size, output, 2)) << source_size;
    EXPECT_FALSE(decode(block, block.size(), output_size - 1, output, 2));

    /// Reject an offset one byte beyond the history, including the new literals.
    const auto invalid = makeBlock(14, 257, prefix_size + 14 + 1, 16);
    EXPECT_FALSE(decode(invalid, invalid.size(), output_size, output, 2));
}
