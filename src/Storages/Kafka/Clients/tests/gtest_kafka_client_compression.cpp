#include <Storages/Kafka/Clients/Protocol/Compression.h>

#include "config.h"

#include <Storages/Kafka/Clients/Error.h>

#include <gtest/gtest.h>

#include <base/types.h>

#include "MemoryPeak.h"

#if USE_SNAPPY
#    include <snappy.h>
#endif

#include <cstring>
#include <string_view>
#include <vector>

using DB::Kafka::Bytes;
using DB::Kafka::ErrorKind;
using DB::Kafka::Protocol::compress;
using DB::Kafka::Protocol::compressionSupported;
using DB::Kafka::Protocol::CompressionType;
using DB::Kafka::Protocol::compressionTypeName;
using DB::Kafka::Protocol::decompress;

namespace
{

std::vector<String> testPayloads()
{
    /// 1 MiB of a repeating 0..255 pattern — spans several codec blocks.
    String patterned(1 << 20, '\0');
    for (size_t i = 0; i < patterned.size(); ++i)
        patterned[i] = static_cast<char>(i % 256);

    return {
        String(),
        String("hello"),
        std::move(patterned),
        String("with\0zero\0bytes", 15),
    };
}

void expectRoundtrip(CompressionType type, int level = -1)
{
    for (const auto & payload : testPayloads())
    {
        const Bytes compressed = compress(type, payload, level);
        /// EXPECT_TRUE instead of EXPECT_EQ: a failure must not dump a 1 MiB blob.
        EXPECT_TRUE(std::string_view(decompress(type, compressed)) == payload)
            << compressionTypeName(type) << " roundtrip broke a payload of " << payload.size() << " bytes";
    }
}

void expectProtocolError(CompressionType type, std::string_view corrupt)
{
    try
    {
        decompress(type, corrupt);
        FAIL() << "Expected DB::Kafka::Exception for corrupt " << compressionTypeName(type) << " input";
    }
    catch (const DB::Kafka::Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::Protocol) << e.message();
    }
}

}

TEST(KafkaClientCompression, NonePassesThrough)
{
    for (const auto & payload : testPayloads())
    {
        EXPECT_TRUE(compress(CompressionType::None, payload) == payload);
        EXPECT_TRUE(std::string_view(decompress(CompressionType::None, payload)) == payload);
    }
}

TEST(KafkaClientCompression, GzipRoundtrip)
{
    expectRoundtrip(CompressionType::Gzip);
}

TEST(KafkaClientCompression, GzipRoundtripExplicitLevel)
{
    expectRoundtrip(CompressionType::Gzip, 1);
}

TEST(KafkaClientCompression, GzipEmitsGzipWrapper)
{
    /// Kafka interop needs the gzip wrapper, not a raw zlib stream.
    const Bytes compressed = compress(CompressionType::Gzip, "hello");
    ASSERT_GE(compressed.size(), 2u);
    EXPECT_EQ(static_cast<UInt8>(compressed[0]), 0x1F);
    EXPECT_EQ(static_cast<UInt8>(compressed[1]), 0x8B);
}

TEST(KafkaClientCompression, GzipDataOfSeveralMembersIsDecodedWhole)
{
    /// What `GZIPInputStream` of the Java client reads: the members one after another. The second one
    /// is longer than the first piece of the output, and the third one has no data.
    const String first = "the records of the first member";
    const String second(100000, 'x');
    const String last = "the last one";

    Bytes compressed = compress(CompressionType::Gzip, first);
    compressed += compress(CompressionType::Gzip, second);
    compressed += compress(CompressionType::Gzip, "");
    compressed += compress(CompressionType::Gzip, last);

    EXPECT_TRUE(std::string_view(decompress(CompressionType::Gzip, compressed)) == first + second + last);
}

TEST(KafkaClientCompression, GzipBytesAfterAMemberThatAreNotAMemberAreRejected)
{
    const Bytes member = compress(CompressionType::Gzip, "hello");
    ASSERT_TRUE(decompress(CompressionType::Gzip, member) == "hello");

    /// One byte is less than the header of a member needs; the last ones are the beginning of a header.
    for (const std::string_view rest : {std::string_view("\0", 1), std::string_view("not a member"), std::string_view("\x1f\x8b", 2)})
        expectProtocolError(CompressionType::Gzip, member + String(rest));

    /// A second member that is cut, at its trailer and in its header.
    expectProtocolError(CompressionType::Gzip, member + member.substr(0, member.size() - 1));
    expectProtocolError(CompressionType::Gzip, member + member.substr(0, 5));
}

TEST(KafkaClientCompression, DataOfSeveralFramesIsDecodedWholeByTheOtherCodecs)
{
    /// The same as for the members of gzip, for the frames of LZ4 and of zstd.
    for (const auto type : {CompressionType::Lz4, CompressionType::Zstd})
    {
        const String first = "the records of the first frame";
        const String second(100000, 'x');
        const String last = "the last one";

        Bytes compressed = compress(type, first);
        compressed += compress(type, second);
        compressed += compress(type, "");
        compressed += compress(type, last);
        EXPECT_TRUE(std::string_view(decompress(type, compressed)) == first + second + last) << compressionTypeName(type);

        expectProtocolError(type, compress(type, first) + "not a frame");
        expectProtocolError(type, compress(type, first) + String(1, '\0'));
    }
}

TEST(KafkaClientCompression, Lz4Roundtrip)
{
    expectRoundtrip(CompressionType::Lz4);
}

TEST(KafkaClientCompression, ZstdRoundtrip)
{
    expectRoundtrip(CompressionType::Zstd);
}

TEST(KafkaClientCompression, ZstdRoundtripExplicitLevel)
{
    expectRoundtrip(CompressionType::Zstd, 5);
}

TEST(KafkaClientCompression, CorruptInputThrowsProtocolError)
{
    const String corrupt = "garbage that is not a valid compressed stream";
    expectProtocolError(CompressionType::Gzip, corrupt);
    expectProtocolError(CompressionType::Lz4, corrupt);
    expectProtocolError(CompressionType::Zstd, corrupt);
#if USE_SNAPPY
    expectProtocolError(CompressionType::Snappy, corrupt);
#endif
}

TEST(KafkaClientCompression, DataThatDoesNotFitIntoTheMemoryLimitIsRefused)
{
    /// A few kilobytes of a batch are megabytes after the decompression when the producer wanted it so.
    /// The limit of the memory of the one who reads applies to them.
    const String payload(32 << 20, 'a');
    constexpr Int64 limit = 4 << 20;

    std::vector<CompressionType> types{CompressionType::Gzip, CompressionType::Lz4, CompressionType::Zstd};
#if USE_SNAPPY
    types.push_back(CompressionType::Snappy);
#endif
    for (const auto type : types)
    {
        const Bytes compressed = compress(type, payload);
        ASSERT_LT(compressed.size(), payload.size() / 16) << compressionTypeName(type);
        EXPECT_TRUE(DB::Kafka::Tests::memoryLimitRefuses(limit, [&] { decompress(type, compressed); })) << compressionTypeName(type);
        /// With room for them, the same bytes are the data.
        EXPECT_FALSE(DB::Kafka::Tests::memoryLimitRefuses(Int64{1} << 30, [&]
        {
            EXPECT_TRUE(std::string_view(decompress(type, compressed)) == payload) << compressionTypeName(type);
        })) << compressionTypeName(type);
    }
}

TEST(KafkaClientCompression, SupportedCodecs)
{
    EXPECT_TRUE(compressionSupported(CompressionType::None));
    EXPECT_TRUE(compressionSupported(CompressionType::Gzip));
    EXPECT_TRUE(compressionSupported(CompressionType::Lz4));
    EXPECT_TRUE(compressionSupported(CompressionType::Zstd));
#if USE_SNAPPY
    EXPECT_TRUE(compressionSupported(CompressionType::Snappy));
#else
    EXPECT_FALSE(compressionSupported(CompressionType::Snappy));
#endif
}

#if USE_SNAPPY

TEST(KafkaClientCompression, SnappyRoundtrip)
{
    expectRoundtrip(CompressionType::Snappy);
}

TEST(KafkaClientCompression, SnappyEmitsXerialFraming)
{
    /// Java's SnappyInputStream rejects anything without this header.
    const char expected_magic[8] = {'\x82', 'S', 'N', 'A', 'P', 'P', 'Y', '\0'};
    const Bytes compressed = compress(CompressionType::Snappy, "hello");
    ASSERT_GE(compressed.size(), sizeof(expected_magic));
    EXPECT_EQ(memcmp(compressed.data(), expected_magic, sizeof(expected_magic)), 0);
}

TEST(KafkaClientCompression, SnappyDecodesRawBlocks)
{
    /// librdkafka sends one bare snappy block without the xerial framing.
    const String payload = "raw snappy block produced by librdkafka";
    String raw_block;
    snappy::Compress(payload.data(), payload.size(), &raw_block);
    EXPECT_TRUE(std::string_view(decompress(CompressionType::Snappy, raw_block)) == payload);
}

TEST(KafkaClientCompression, SnappyBlockThatDeclaresMoreThanItCanHoldIsRejectedBeforeTheAllocation)
{
    /// The length of 512 MiB as a varint, and three bytes of data after it.
    const String block("\x80\x80\x80\x80\x02\x00\x61\x61", 8);

    const Int64 peak = DB::Kafka::Tests::peakMemoryOf([&]
    {
        try
        {
            decompress(CompressionType::Snappy, block);
            FAIL() << "Expected DB::Kafka::Exception";
        }
        catch (const DB::Kafka::Exception & e)
        {
            EXPECT_EQ(e.getKind(), ErrorKind::Protocol) << e.message();
            EXPECT_TRUE(String(e.message()).contains("more than it can hold")) << e.message();
        }
    });
    EXPECT_LE(peak, Int64{1} << 20);
}

TEST(KafkaClientCompression, SnappyDataOfTheHighestRatioIsDecoded)
{
    /// A run of one byte is what snappy compresses the most: copies of 64 bytes in three bytes each.
    /// The check of the declared length must not refuse it.
    const String payload(4 << 20, 'a');

    String raw_block;
    snappy::Compress(payload.data(), payload.size(), &raw_block);
    EXPECT_GT(payload.size() / raw_block.size(), 20u);
    EXPECT_TRUE(std::string_view(decompress(CompressionType::Snappy, raw_block)) == payload);

    EXPECT_TRUE(std::string_view(decompress(CompressionType::Snappy, compress(CompressionType::Snappy, payload))) == payload);
}

#endif
