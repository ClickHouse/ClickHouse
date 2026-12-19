#include <gtest/gtest.h>

#include <zlib.h>

#include <cstring>
#include <string>
#include <vector>


namespace
{

std::vector<Bytef> compressZlib(const std::string & data, bool empty_dictionary)
{
    z_stream stream{};
    EXPECT_EQ(deflateInit(&stream, Z_DEFAULT_COMPRESSION), Z_OK);

    if (empty_dictionary)
    {
        const Bytef dictionary[1] = {0};
        EXPECT_EQ(deflateSetDictionary(&stream, dictionary, 0), Z_OK);
    }

    std::vector<Bytef> out(deflateBound(&stream, data.size()));
    stream.next_in = reinterpret_cast<const Bytef *>(data.data());
    stream.avail_in = static_cast<uInt>(data.size());
    stream.next_out = out.data();
    stream.avail_out = static_cast<uInt>(out.size());
    EXPECT_EQ(deflate(&stream, Z_FINISH), Z_STREAM_END);
    out.resize(stream.total_out);
    deflateEnd(&stream);
    return out;
}

}

/// An empty dictionary is not announced in the zlib header, as in zlib: an ordinary decoder can read the stream.
TEST(ZlibApi, EmptyDictionaryIsNotAnnounced)
{
    const std::string data = "Hello, Hello, Hello, World!";
    const auto compressed = compressZlib(data, true);
    ASSERT_GE(compressed.size(), 2u);
    EXPECT_EQ(compressed[1] & 0x20, 0) << "FDICT must not be set";

    std::vector<Bytef> decompressed(data.size());
    uLongf decompressed_size = decompressed.size();
    ASSERT_EQ(uncompress(decompressed.data(), &decompressed_size, compressed.data(), compressed.size()), Z_OK);
    EXPECT_EQ(std::string(reinterpret_cast<const char *>(decompressed.data()), decompressed_size), data);
}

/// Stopping at the boundaries of blocks is not implemented, so it is rejected instead of being silently ignored.
TEST(ZlibApi, InflateRejectsBlockBoundaryModes)
{
    const auto compressed = compressZlib("some data", false);

    for (int flush : {Z_BLOCK, Z_TREES, -1, Z_TREES + 1})
    {
        z_stream stream{};
        ASSERT_EQ(inflateInit(&stream), Z_OK);
        Bytef out[64];
        stream.next_in = compressed.data();
        stream.avail_in = static_cast<uInt>(compressed.size());
        stream.next_out = out;
        stream.avail_out = sizeof(out);
        EXPECT_EQ(inflate(&stream, flush), Z_STREAM_ERROR) << "flush " << flush;
        EXPECT_EQ(stream.avail_in, compressed.size()) << "flush " << flush;
        inflateEnd(&stream);
    }
}

/// Invalid pointers are reported as `Z_STREAM_ERROR`, as in zlib.
TEST(ZlibApi, Uncompress2ValidatesArguments)
{
    const auto compressed = compressZlib("some data", false);
    Bytef out[64];

    uLongf out_size = sizeof(out);
    uLong in_size = compressed.size();
    EXPECT_EQ(uncompress2(out, &out_size, nullptr, &in_size), Z_STREAM_ERROR);

    out_size = sizeof(out);
    in_size = compressed.size();
    EXPECT_EQ(uncompress2(nullptr, &out_size, compressed.data(), &in_size), Z_STREAM_ERROR);

    in_size = compressed.size();
    EXPECT_EQ(uncompress2(out, nullptr, compressed.data(), &in_size), Z_STREAM_ERROR);

    out_size = sizeof(out);
    EXPECT_EQ(uncompress2(out, &out_size, compressed.data(), nullptr), Z_STREAM_ERROR);

    out_size = sizeof(out);
    in_size = compressed.size();
    EXPECT_EQ(uncompress2(out, &out_size, compressed.data(), &in_size), Z_OK);
    EXPECT_EQ(out_size, 9u);
}
