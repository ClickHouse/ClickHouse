#include <IO/DeflateOneShot.h>
#include <IO/CompressionMethod.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/ZlibDeflatingWriteBuffer.h>
#include <IO/ZlibInflatingReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/tests/zlib_api_helpers.h>

#include <gtest/gtest.h>

#include <random>
#include <string>
#include <vector>

using namespace DB;

namespace
{

std::string makeData(size_t size)
{
    std::string out;
    out.reserve(size);
    std::mt19937 rng(777); /// NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp) deterministic test data on purpose
    while (out.size() < size)
    {
        if (rng() % 2)
            out += "ClickHouse is a column-oriented database management system. ";
        else
            out.push_back(static_cast<char>(rng()));
    }
    out.resize(size);
    return out;
}

/// Compress with the write buffer, writing the input in small pieces so that the buffer is filled several times
/// (several chunks in one stream).
std::string compress(const std::string & data, CompressionMethod method, int level, size_t buf_size, size_t chunk)
{
    std::string compressed;
    {
        ZlibDeflatingWriteBuffer wb(std::make_unique<WriteBufferFromString>(compressed), method, level, buf_size);
        for (size_t pos = 0; pos < data.size(); pos += chunk)
            wb.write(data.data() + pos, std::min(chunk, data.size() - pos));
        wb.finalize();
    }
    return compressed;
}

}

class ZlibDeflatingWriteBufferTest : public ::testing::TestWithParam<CompressionMethod> {};

TEST_P(ZlibDeflatingWriteBufferTest, RoundTrip)
{
    const CompressionMethod method = GetParam();
    for (size_t size : {size_t(0), size_t(10), size_t(5000), size_t(200000)})
    {
        const std::string data = makeData(size);
        for (int level : {-1, 0, 1, 6, 12})
        {
            const std::string c1 = compress(data, method, level, 1024, 100);     /// A tiny buffer: many chunks.
            const std::string c2 = compress(data, method, level, 1 << 16, 4096); /// A bigger buffer.
            for (const auto & c : {c1, c2})
            {
                ZlibInflatingReadBuffer in(std::make_unique<ReadBufferFromString>(c), method);
                std::string restored;
                readStringUntilEOF(restored, in);
                EXPECT_EQ(restored, data) << "size=" << size << " level=" << level;

                /// The C API of zlib must read it as well: it goes through other code.
                std::string restored_by_api;
                EXPECT_EQ(ZlibAPIForTests::decompress(c, method, restored_by_api, 333, 5000), Z_STREAM_END) << "size=" << size << " level=" << level;
                EXPECT_EQ(restored_by_api, data) << "size=" << size << " level=" << level;
            }
        }
    }
}

/// The function for a whole buffer decodes exactly one stream, so if it decodes the whole output to exactly
/// the original size, the output is a single stream.
TEST_P(ZlibDeflatingWriteBufferTest, OutputIsSingleMember)
{
    const CompressionMethod method = GetParam();
    for (size_t size : {size_t(1), size_t(5000), size_t(200000)})
    {
        const std::string data = makeData(size);
        const std::string c = compress(data, method, 6, 1024, 100); /// Many chunks.
        std::vector<char> restored(size);
        DeflateOneShot::decompress(method, c.data(), c.size(), restored.data(), size);
        EXPECT_EQ(std::string_view(restored.data(), size), std::string_view(data)) << "size=" << size;
    }
}

TEST_P(ZlibDeflatingWriteBufferTest, LevelOutOfRange)
{
    const CompressionMethod method = GetParam();
    for (int level : {-2, 13, 100})
    {
        std::string compressed;
        EXPECT_THROW(
            ZlibDeflatingWriteBuffer(std::make_unique<WriteBufferFromString>(compressed), method, level),
            Exception) << "level=" << level;
    }
}

TEST_P(ZlibDeflatingWriteBufferTest, EmptyOutput)
{
    const CompressionMethod method = GetParam();

    /// Without data, an empty stream is written, unless the caller does not want it.
    {
        std::string compressed;
        {
            ZlibDeflatingWriteBuffer wb(std::make_unique<WriteBufferFromString>(compressed), method, 3, DBMS_DEFAULT_BUFFER_SIZE, nullptr, 0, false);
            wb.finalize();
        }
        EXPECT_TRUE(compressed.empty());
    }
    {
        std::string compressed;
        {
            ZlibDeflatingWriteBuffer wb(std::make_unique<WriteBufferFromString>(compressed), method, 3);
            wb.finalize();
        }
        EXPECT_FALSE(compressed.empty());
        std::string restored;
        EXPECT_EQ(ZlibAPIForTests::decompress(compressed, method, restored), Z_STREAM_END);
        EXPECT_TRUE(restored.empty());
    }
}

INSTANTIATE_TEST_SUITE_P(
    GzipAndZlib,
    ZlibDeflatingWriteBufferTest,
    ::testing::Values(CompressionMethod::Gzip, CompressionMethod::Zlib));
