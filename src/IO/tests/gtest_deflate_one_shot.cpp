#include <IO/DeflateOneShot.h>
#include <IO/CompressionMethod.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ZlibDeflatingWriteBuffer.h>
#include <IO/ZlibInflatingReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/tests/zlib_api_helpers.h>
#include <Common/Exception.h>

#include <gtest/gtest.h>

#include <random>
#include <string>
#include <vector>

using namespace DB;

namespace
{

/// A mix of compressible (repetitive) and incompressible (random) data.
std::string makeData(size_t size)
{
    std::string out;
    out.reserve(size);
    std::mt19937 rng(12345); /// NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp) deterministic test data on purpose
    while (out.size() < size)
    {
        if (rng() % 3 == 0)
            out += "the quick brown fox jumps over the lazy dog 0123456789 ";
        else
            out.push_back(static_cast<char>(rng()));
    }
    out.resize(size);
    return out;
}

}

class DeflateOneShotTest : public ::testing::TestWithParam<CompressionMethod> {};

TEST_P(DeflateOneShotTest, RoundTrip)
{
    const CompressionMethod method = GetParam();
    for (size_t size : {size_t(0), size_t(1), size_t(100), size_t(65536), size_t(1'000'003)})
    {
        const std::string data = makeData(size);
        for (int level : {0, 1, 3, 6, 9, 12})
        {
            std::vector<char> compressed(DeflateOneShot::compressBound(method, size));
            const size_t csize = DeflateOneShot::compress(method, level, data.data(), size, compressed.data(), compressed.size());
            ASSERT_GT(csize, 0u) << "size=" << size << " level=" << level;

            std::vector<char> restored(size);
            DeflateOneShot::decompress(method, compressed.data(), csize, restored.data(), size);
            ASSERT_EQ(std::string_view(restored.data(), size), std::string_view(data.data(), size))
                << "size=" << size << " level=" << level;
        }
    }
}

/// The functions for whole buffers, the buffers, and the C API of zlib for the third-party libraries
/// must read the output of each other.
TEST_P(DeflateOneShotTest, CrossCompatible)
{
    const CompressionMethod method = GetParam();
    const std::string data = makeData(500'000);

    /// The write buffer -> the function.
    {
        std::string compressed;
        {
            ZlibDeflatingWriteBuffer wb(std::make_unique<WriteBufferFromString>(compressed), method, 6);
            wb.write(data.data(), data.size());
            wb.finalize();
        }
        std::vector<char> restored(data.size());
        DeflateOneShot::decompress(method, compressed.data(), compressed.size(), restored.data(), data.size());
        ASSERT_EQ(std::string_view(restored.data(), data.size()), std::string_view(data));
    }

    /// The C API of zlib -> the function.
    for (int level : {1, 6, 9})
    {
        const std::string compressed = ZlibAPIForTests::compress(data, method, level, 100'000, 1000);
        std::vector<char> restored(data.size());
        DeflateOneShot::decompress(method, compressed.data(), compressed.size(), restored.data(), data.size());
        ASSERT_EQ(std::string_view(restored.data(), data.size()), std::string_view(data)) << "level=" << level;
    }

    /// The function -> the read buffer and the C API of zlib.
    for (int level : {1, 6, 12})
    {
        std::vector<char> buf(DeflateOneShot::compressBound(method, data.size()));
        const size_t csize = DeflateOneShot::compress(method, level, data.data(), data.size(), buf.data(), buf.size());
        const std::string compressed(buf.data(), csize);

        ZlibInflatingReadBuffer rb(std::make_unique<ReadBufferFromString>(compressed), method);
        std::string restored;
        readStringUntilEOF(restored, rb);
        ASSERT_EQ(restored, data) << "level=" << level;

        std::string restored_by_api;
        ASSERT_EQ(ZlibAPIForTests::decompress(compressed, method, restored_by_api, 777, 3000), Z_STREAM_END) << "level=" << level;
        ASSERT_EQ(restored_by_api, data) << "level=" << level;
    }
}

TEST_P(DeflateOneShotTest, MalformedInputThrows)
{
    const CompressionMethod method = GetParam();
    const std::string garbage = "this is definitely not a valid compressed stream";
    std::vector<char> out(1024);
    EXPECT_THROW(
        DeflateOneShot::decompress(method, garbage.data(), garbage.size(), out.data(), out.size()),
        Exception);
}

TEST_P(DeflateOneShotTest, WrongUncompressedSizeThrows)
{
    const CompressionMethod method = GetParam();
    const std::string data = makeData(10'000);
    std::vector<char> compressed(DeflateOneShot::compressBound(method, data.size()));
    const size_t csize = DeflateOneShot::compress(method, 6, data.data(), data.size(), compressed.data(), compressed.size());

    std::vector<char> too_small(data.size() / 2);
    EXPECT_THROW(
        DeflateOneShot::decompress(method, compressed.data(), csize, too_small.data(), too_small.size()),
        Exception);

    std::vector<char> too_large(data.size() * 2);
    EXPECT_THROW(
        DeflateOneShot::decompress(method, compressed.data(), csize, too_large.data(), too_large.size()),
        Exception);
}

INSTANTIATE_TEST_SUITE_P(
    GzipAndZlib,
    DeflateOneShotTest,
    ::testing::Values(CompressionMethod::Gzip, CompressionMethod::Zlib));
