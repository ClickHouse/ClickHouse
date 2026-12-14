#include <Compression/ICompressionCodec.h>
#include <Compression/registerCompressionCodecs.h>

#include <gtest/gtest.h>

using namespace DB;

namespace
{

/// `doDecompressData` is protected; a derived class can still form a pointer to it and call it on any codec.
struct DecompressDataAccess : ICompressionCodec
{
    static UInt32 call(const ICompressionCodec & codec, const char * source, UInt32 source_size, char * dest, UInt32 uncompressed_size)
    {
        return (codec.*&DecompressDataAccess::doDecompressData)(source, source_size, dest, uncompressed_size);
    }
};

}

/// An empty output buffer may have no memory at all, so `dest` is null when there is nothing to decompress.
TEST(CompressionCodecDoubleDelta, DecompressIntoEmptyBuffer)
{
    const auto codec = getCompressionCodecDoubleDelta(1);
    /// Width 1, no bytes to skip, one item with the value 42.
    const char source[] = {1, 0, 1, 0, 0, 0, 42};

    char value = 0;
    ASSERT_EQ(DecompressDataAccess::call(*codec, source, sizeof(source), &value, 1), 1);
    ASSERT_EQ(value, 42);

    EXPECT_EQ(DecompressDataAccess::call(*codec, source, sizeof(source), nullptr, 0), 0);
}
