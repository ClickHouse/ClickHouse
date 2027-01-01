#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/PODArray.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeIndexTextPostingListCodec.h>

#include <fmt/ranges.h>
#include <roaring/roaring.hh>

#include <algorithm>
#include <cstring>
#include <limits>
#include <random>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int CORRUPTED_DATA;
}

namespace
{

/// Wraps `payload` the way `PostingsSerialization::serialize` writes an uncompressed posting list:
/// [VarUInt: number of bytes][portable serialization of a roaring bitmap].
String encodePostingsPayload(const String & payload)
{
    WriteBufferFromOwnString out;
    writeVarUInt(payload.size(), out);
    out.write(payload.data(), payload.size());
    return out.str();
}

String serializePostings(const PostingList & postings)
{
    String payload(postings.getSizeInBytes(), '\0');
    postings.write(payload.data());
    return payload;
}

/// Strictly increasing row ids spanning three packed blocks.
std::vector<UInt32> makeSortedList()
{
    std::vector<UInt32> sorted(300);
    for (size_t i = 0; i < sorted.size(); ++i)
        sorted[i] = static_cast<UInt32>(1000 + 3 * i);
    return sorted;
}

/// Strictly increasing row ids with a gap of 2^26 every 64 row ids, so that the blocks have wide deltas.
std::vector<UInt32> makeSortedListWithLargeGaps()
{
    std::vector<UInt32> sorted(300);
    for (size_t i = 0; i < sorted.size(); ++i)
        sorted[i] = static_cast<UInt32>(1000 + 3 * i + (i / 64) * (UInt64{1} << 26));
    return sorted;
}

/// Row ids that do not strictly increase, while the first and the last ones match the range of the segment: an interior
/// row id beyond the range, two interior row ids swapped, a duplicate inside a block, a duplicate across a block
/// boundary, and small steps that wrap around UInt32.
std::vector<std::vector<UInt32>> makeUnorderedLists()
{
    const auto sorted = makeSortedList();

    auto beyond_range = sorted;
    beyond_range[10] = sorted.back() + 10;

    auto swapped = sorted;
    std::swap(swapped[10], swapped[11]);

    auto duplicate_inside_block = sorted;
    duplicate_inside_block[50] = duplicate_inside_block[49];

    auto duplicate_across_blocks = sorted;
    duplicate_across_blocks[128] = duplicate_across_blocks[127];

    std::vector<UInt32> wrapping(300);
    for (size_t i = 0; i < wrapping.size(); ++i)
        wrapping[i] = static_cast<UInt32>(std::numeric_limits<UInt32>::max() - 10 + i);

    return {beyond_range, swapped, duplicate_inside_block, duplicate_across_blocks, wrapping};
}

PostingList decodePostings(const String & encoded)
{
    PostingListCodecNone codec;
    ReadBufferFromString in(encoded);
    PostingList postings;
    PaddedPODArray<char> buffer;
    codec.decode(in, std::numeric_limits<UInt64>::max(), postings, TextIndexScoringKind::None, buffer);
    return postings;
}

template <typename F>
void expectCorruptedData(F && f, const std::vector<UInt32> & row_ids)
{
    try
    {
        f();
        ADD_FAILURE() << "Expected CORRUPTED_DATA for row ids " << fmt::format("{}", fmt::join(row_ids, ", "));
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA) << e.message();
    }
}

/// Raw postings with an interior row id out of the strictly increasing order, while the first and the last row ids
/// are equal to the row range of the token: the interior row id may lie far outside the range.
const std::vector<std::vector<UInt32>> malformed_raw_row_ids =
{
    {0, 1048576, 5},
    {0, 3, 3, 5},
    {0, 4, 2, 5},
    {0, 1, 2, 3, 4, 5, std::numeric_limits<UInt32>::max(), 7},
    {0, 1, 2, 3, 4, 5, 6, 8, 7, 9, 10, 11},
};

/// The token info and the raw postings in `.pst` written the way the index writer does for `row_ids`.
TokenPostingsInfo makeRawTokenInfo(const std::vector<UInt32> & row_ids, const std::vector<UInt32> & weights, String & postings)
{
    using enum PostingsSerialization::Flags;

    TokenPostingsInfo info;
    info.header = RawPostings | SingleBlock;
    if (!weights.empty())
        info.header |= HasWeights;
    info.cardinality = static_cast<UInt32>(row_ids.size());
    info.offsets.emplace_back(0);
    info.ranges.emplace_back(row_ids.front(), row_ids.back());

    WriteBufferFromOwnString out;
    TextIndexSerialization::serializeRawPostings(row_ids, weights, out);
    postings = out.str();
    return info;
}

/// The token info with embedded postings serialized the way the dictionary block stores it.
String serializeEmbeddedTokenInfo(const std::vector<UInt32> & row_ids)
{
    using enum PostingsSerialization::Flags;

    TokenPostingsInfo info;
    info.header = RawPostings | EmbeddedPostings;
    info.cardinality = static_cast<UInt32>(row_ids.size());

    WriteBufferFromOwnString out;
    TextIndexSerialization::serializeTokenInfo(out, info);
    TextIndexSerialization::serializeRawPostings(row_ids, {}, out);
    return out.str();
}

PostingsSerialization makeRawPostingsSerialization(TextIndexScoringKind scoring)
{
    return PostingsSerialization(std::make_unique<PostingListCodecNone>(), MergeTreeTextIndexSerializationVersion::V3_WithScoring, scoring);
}

using RowIds = std::vector<UInt32>;

/// One segment of a block-compressed posting list, as the index writer serializes it.
String encodeSegment(IPostingListCodec::Type type, const RowIds & row_ids)
{
    const auto codec_for_context = PostingListCodecFactory::createPostingListCodec(type);
    const PostingListBuildContext context{.codec = *codec_for_context, .segment_size = 1 << 20};
    SegmentedPostingListCodec codec(type, 1 << 20, TextIndexScoringKind::None);
    codec.append(row_ids, /*weights=*/ {}, context);
    TokenPostingsInfo info;
    WriteBufferFromOwnString out;
    codec.serializeTo(out, info);
    return out.str();
}

PostingList decodeSegment(IPostingListCodec::Type type, const String & encoded)
{
    ReadBufferFromString in(encoded);
    PostingList postings;
    PaddedPODArray<char> buffer;
    if (type == IPostingListCodec::Type::PFor)
        PostingListCodecPFor{}.decode(in, std::numeric_limits<UInt64>::max(), postings, TextIndexScoringKind::None, buffer);
    else
        PostingListCodecBitpacking{}.decode(in, std::numeric_limits<UInt64>::max(), postings, TextIndexScoringKind::None, buffer);
    return postings;
}

RowIds makeRowIds(UInt32 begin, UInt32 count, UInt32 step)
{
    RowIds row_ids(count);
    for (UInt32 i = 0; i < count; ++i)
        row_ids[i] = begin + i * step;
    return row_ids;
}

/// `addMany` of the row ids of each container, or `addRangeClosed` if they are more than 3 consecutive row ids.
PostingList makeExpectedBitmap(const RowIds & row_ids)
{
    PostingList expected;
    for (size_t begin = 0; begin < row_ids.size();)
    {
        size_t end = begin + 1;
        while (end < row_ids.size() && row_ids[end] >> 16 == row_ids[begin] >> 16)
            ++end;

        const size_t count = end - begin;
        if (count > 3 && row_ids[end - 1] - row_ids[begin] + 1 == count)
            expected.addRangeClosed(row_ids[begin], row_ids[end - 1]);
        else
            expected.addMany(count, row_ids.data() + begin);
        begin = end;
    }
    return expected;
}

}

/// Bounding the deserialization must not reject posting lists that the index writer produces.
TEST(TextIndexPostingsDeserializationTest, RoundTrip)
{
    PostingList empty;

    PostingList array_container;
    for (uint32_t row_id = 0; row_id < 100; ++row_id)
        array_container.add(row_id * 7);

    /// More than 4096 row ids per 65536-row range are stored as a bitset container.
    PostingList bitset_container;
    for (uint32_t row_id = 0; row_id < 30000; ++row_id)
        bitset_container.add(row_id * 2);

    PostingList run_container;
    run_container.addRangeClosed(1000, 500000);
    run_container.runOptimize();

    for (const auto & postings : {empty, array_container, bitset_container, run_container})
    {
        auto decoded = decodePostings(encodePostingsPayload(serializePostings(postings)));
        EXPECT_EQ(decoded.cardinality(), postings.cardinality());
        EXPECT_TRUE(decoded == postings);
    }
}

/// A container that claims more values than the declared payload holds must not be deserialized:
/// the deserializer would read past the end of the buffer and return leaked heap bytes as row ids.
TEST(TextIndexPostingsDeserializationTest, TruncatedPayloadRejected)
{
    PostingList postings;
    for (uint32_t row_id = 0; row_id < 3 * 4096; ++row_id)
        postings.add(row_id * 16);

    const String payload = serializePostings(postings);
    ASSERT_GT(payload.size(), 64u);

    /// Truncate the payload while the declared size stays consistent with what is actually passed in,
    /// so only the container headers claim data that is not there. `Roaring::readSafe` reports this as
    /// `std::runtime_error`, so assert on the common base rather than on the concrete exception type.
    for (size_t size : {payload.size() / 2, payload.size() - 1})
    {
        const String truncated = payload.substr(0, size);
        EXPECT_THROW(decodePostings(encodePostingsPayload(truncated)), std::exception) << "size = " << size;
    }
}

/// A compressed segment whose decoded row ids do not strictly increase is rejected, while its first and last
/// row ids are consistent. The encoder stores whatever deltas it gets, so it produces such segments from unordered input.
TEST(TextIndexPostingsDeserializationTest, UnorderedSegmentRejected)
{
    for (auto codec_type : {IPostingListCodec::Type::Bitpacking, IPostingListCodec::Type::PFor})
    {
        auto codec = PostingListCodecFactory::createPostingListCodec(codec_type);

        for (const auto & sorted : {makeSortedList(), makeSortedListWithLargeGaps()})
        {
            const String encoded = encodeSegment(codec_type, sorted);
            PaddedPODArray<char> buffer;
            {
                ReadBufferFromString in(encoded);
                PaddedPODArray<UInt32> row_ids;
                codec->decode(in, sorted.size(), row_ids, TextIndexScoringKind::None, buffer);
                EXPECT_TRUE(std::ranges::equal(row_ids, sorted));
            }
            {
                ReadBufferFromString in(encoded);
                PostingList postings;
                codec->decode(in, sorted.size(), postings, TextIndexScoringKind::None, buffer);
                EXPECT_EQ(postings.cardinality(), sorted.size());
            }
        }

        for (const auto & unordered : makeUnorderedLists())
        {
            const String encoded = encodeSegment(codec_type, unordered);
            PaddedPODArray<char> buffer;

            {
                ReadBufferFromString in(encoded);
                PaddedPODArray<UInt32> row_ids;
                EXPECT_THROW(codec->decode(in, unordered.size(), row_ids, TextIndexScoringKind::None, buffer), Exception);
            }
            {
                ReadBufferFromString in(encoded);
                PostingList postings;
                EXPECT_THROW(codec->decode(in, unordered.size(), postings, TextIndexScoringKind::None, buffer), Exception);
            }
        }
    }
}

/// Portable bitmaps that `readSafe` accepts, edited so that their row ids do not strictly increase
/// or a bitset container has another number of set bits than its stored cardinality.
TEST(TextIndexPostingsDeserializationTest, ForgedBitmapRejected)
{
    auto patch_uint16 = [](String & payload, size_t offset, UInt16 value)
    {
        memcpy(payload.data() + offset, &value, sizeof(value));
    };
    auto read_uint32 = [](const String & payload, size_t offset)
    {
        UInt32 value = 0;
        memcpy(&value, payload.data() + offset, sizeof(value));
        return value;
    };

    std::vector<std::pair<String, String>> forged;

    /// Without run containers the header is the cookie, the number of containers, a key and a cardinality
    /// per container and an offset per container, so an array of one container starts at byte 16.
    PostingList array_container;
    for (UInt32 row_id = 0; row_id < 100; ++row_id)
        array_container.add(row_id * 7);
    {
        String payload = serializePostings(array_container);
        ASSERT_EQ(read_uint32(payload, 0), 12346u);
        patch_uint16(payload, 16 + 2 * 10, 50000);
        forged.emplace_back("array value beyond the maximum", payload);

        payload = serializePostings(array_container);
        patch_uint16(payload, 16 + 2 * 10, 7 * 11);
        forged.emplace_back("duplicate array value", payload);
    }

    PostingList three_containers;
    for (UInt32 key = 0; key < 3; ++key)
        three_containers.add(key << 16);
    {
        String payload = serializePostings(three_containers);
        ASSERT_EQ(read_uint32(payload, 4), 3u);
        patch_uint16(payload, 8 + 4 * 1, 5);
        forged.emplace_back("container key beyond the maximum", payload);
    }

    PostingList bitset_container;
    for (UInt32 row_id = 0; row_id < 30000; ++row_id)
        bitset_container.add(row_id * 2);
    for (UInt32 cardinality : {5000u, 30001u})
    {
        String payload = serializePostings(bitset_container);
        ASSERT_EQ(read_uint32(payload, 0), 12346u);
        patch_uint16(payload, 10, static_cast<UInt16>(cardinality - 1));
        forged.emplace_back(fmt::format("bitset of 30000 values with cardinality {}", cardinality), payload);
    }

    /// With run containers the cookie holds the number of containers and is followed by a bitmap of the run containers.
    /// Below `NO_OFFSET_THRESHOLD` containers there are no offsets, so the runs of one container start at byte 11.
    PostingList run_container;
    run_container.addRangeClosed(1000, 2000);
    run_container.addRangeClosed(3000, 4000);
    run_container.runOptimize();
    {
        String payload = serializePostings(run_container);
        ASSERT_EQ(read_uint32(payload, 0) & 0xFFFF, 12347u);
        patch_uint16(payload, 11 + 4, 1500);
        patch_uint16(payload, 11 + 4 + 2, 2500);
        forged.emplace_back("overlapping runs", payload);

        payload = serializePostings(run_container);
        patch_uint16(payload, 11 + 4 + 2, 63000);
        forged.emplace_back("run beyond the container", payload);
    }

    for (const auto & [name, payload] : forged)
    {
        const String encoded = encodePostingsPayload(payload);
        PostingListCodecNone codec;
        PaddedPODArray<char> buffer;

        for (bool to_array : {false, true})
        {
            ReadBufferFromString in(encoded);
            try
            {
                if (to_array)
                {
                    PaddedPODArray<UInt32> row_ids;
                    codec.decode(in, std::numeric_limits<UInt64>::max(), row_ids, TextIndexScoringKind::None, buffer);
                }
                else
                {
                    PostingList postings;
                    codec.decode(in, std::numeric_limits<UInt64>::max(), postings, TextIndexScoringKind::None, buffer);
                }
                ADD_FAILURE() << "Expected CORRUPTED_DATA for " << name;
            }
            catch (const Exception & e)
            {
                EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA) << name << ": " << e.message();
            }
        }
    }
}

/// The strict order check must not reject raw and embedded postings that the index writer produces.
TEST(TextIndexPostingsDeserializationTest, RawPostingsRoundTrip)
{
    for (const auto & row_ids : std::vector<std::vector<UInt32>>{{7}, {0, 1, 2}, {0, 1048576, std::numeric_limits<UInt32>::max()}})
    {
        const String serialized = serializeEmbeddedTokenInfo(row_ids);
        ReadBufferFromString in(serialized);
        auto info = TextIndexSerialization::deserializeTokenInfo(in, /*with_postings=*/ true);
        EXPECT_EQ(std::vector<UInt32>(info.embedded_postings.begin(), info.embedded_postings.end()), row_ids);
    }

    const std::vector<UInt32> row_ids = {3, 10, 11, 12, 100, 1000, 1048576};
    const std::vector<UInt32> weights = {1, 2, 3, 4, 5, 6, 7};

    String postings;
    auto info = makeRawTokenInfo(row_ids, weights, postings);
    auto serialization = makeRawPostingsSerialization(TextIndexScoringKind::BM25);

    ReadBufferFromString in(postings);
    PaddedPODArray<UInt32> decoded_row_ids;
    PaddedPODArray<UInt32> decoded_weights;
    serialization.deserializeToArray(in, info, 0, decoded_row_ids, &decoded_weights);
    EXPECT_EQ(std::vector<UInt32>(decoded_row_ids.begin(), decoded_row_ids.end()), row_ids);
    EXPECT_EQ(std::vector<UInt32>(decoded_weights.begin(), decoded_weights.end()), weights);

    ReadBufferFromString bitmap_in(postings);
    EXPECT_EQ(serialization.deserializeToBitmap(bitmap_in, info, 0)->cardinality(), row_ids.size());
}

/// The row range check of a segment verifies only the first and the last row ids,
/// so an out-of-order interior row id of raw postings must be rejected on read, before consumers index by it.
TEST(TextIndexPostingsDeserializationTest, RawPostingsOutOfOrderRejected)
{
    for (const auto & row_ids : malformed_raw_row_ids)
    {
        for (bool with_weights : {false, true})
        {
            const std::vector<UInt32> weights = with_weights ? std::vector<UInt32>(row_ids.size(), 2) : std::vector<UInt32>{};
            String postings;
            auto info = makeRawTokenInfo(row_ids, weights, postings);
            auto serialization = makeRawPostingsSerialization(TextIndexScoringKind::BM25);

            expectCorruptedData([&]
            {
                ReadBufferFromString in(postings);
                PaddedPODArray<UInt32> decoded_row_ids;
                PaddedPODArray<UInt32> decoded_weights;
                serialization.deserializeToArray(in, info, 0, decoded_row_ids, &decoded_weights);
            }, row_ids);

            expectCorruptedData([&]
            {
                ReadBufferFromString in(postings);
                PaddedPODArray<UInt32> decoded_row_ids;
                serialization.deserializeToArray(in, info, 0, decoded_row_ids, nullptr);
            }, row_ids);

            expectCorruptedData([&]
            {
                ReadBufferFromString in(postings);
                serialization.deserializeToBitmap(in, info, 0);
            }, row_ids);
        }
    }
}

/// A decoded segment must be the same bitmap as `addMany` of its row ids, with the containers of `makeExpectedBitmap`.
TEST(TextIndexPostingsDeserializationTest, SegmentedCodecBuildsSameBitmapAsAddMany)
{
    std::vector<std::pair<String, RowIds>> cases = {
        {"13 values", makeRowIds(1000, 13, 3)},
        {"3 consecutive values", makeRowIds(1000, 3, 1)},
        {"4 consecutive values", makeRowIds(1000, 4, 1)},
        {"consecutive values but one", [] { auto row_ids = makeRowIds(1000, 5000, 1); row_ids.erase(row_ids.begin() + 2500); return row_ids; }()},
        {"4096 values in one container", makeRowIds(0, 4096, 1)},
        {"4097 values in one container", makeRowIds(0, 4097, 1)},
        {"full container", makeRowIds(0, 65536, 1)},
        {"block across containers", makeRowIds(65500, 201, 1)},
        {"one value per container", makeRowIds(7, 40, 65536 + 7)},
        {"1M consecutive", makeRowIds(5, 1000000, 1)},
        {"1M every other", makeRowIds(0, 1000000, 2)},
    };

    RowIds random_row_ids;
    std::mt19937 rng(42); /// NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp) a reproducible sequence
    for (UInt32 row_id = 0; row_id < (1 << 20); ++row_id)
        if (rng() % 4 == 0)
            random_row_ids.push_back(row_id);
    cases.emplace_back("random 25%", random_row_ids);

    for (UInt32 tail = 1; tail < 128; ++tail)
        cases.emplace_back("tail " + std::to_string(tail), makeRowIds(65000, 128 + tail, 5));

    for (const auto type : {IPostingListCodec::Type::Bitpacking, IPostingListCodec::Type::PFor})
    {
        for (const auto & [name, row_ids] : cases)
        {
            SCOPED_TRACE("codec " + std::to_string(static_cast<int>(type)) + ", " + name);

            PostingList reference;
            reference.addMany(row_ids.size(), row_ids.data());

            const PostingList decoded = decodeSegment(type, encodeSegment(type, row_ids));
            EXPECT_TRUE(decoded == reference);
            EXPECT_EQ(serializePostings(decoded), serializePostings(makeExpectedBitmap(row_ids)));

            const char * reason = nullptr;
            EXPECT_TRUE(roaring::api::roaring_bitmap_internal_validate(&decoded.roaring, &reason)) << (reason ? reason : "");
        }
    }
}

TEST(TextIndexPostingsDeserializationTest, EmbeddedPostingsOutOfOrderRejected)
{
    for (const auto & row_ids : malformed_raw_row_ids)
    {
        if (row_ids.size() > MAX_CARDINALITY_FOR_EMBEDDED_POSTINGS)
            continue;

        const String serialized = serializeEmbeddedTokenInfo(row_ids);
        expectCorruptedData([&]
        {
            ReadBufferFromString in(serialized);
            TextIndexSerialization::deserializeTokenInfo(in, /*with_postings=*/ true);
        }, row_ids);
    }
}

/// Row ids that are not strictly increasing cannot be written by the index writer, and the decoder must not build an invalid bitmap from them.
TEST(TextIndexPostingsDeserializationTest, SegmentedCodecRejectsNonIncreasingRowIds)
{
    RowIds repeated_inside_block = makeRowIds(101, 200, 1);
    repeated_inside_block.insert(repeated_inside_block.begin(), 100);
    repeated_inside_block.insert(repeated_inside_block.begin(), 100);

    /// The first row id of the second block repeats the last row id of the first one.
    RowIds repeated_across_blocks = makeRowIds(0, 128, 1);
    for (UInt32 row_id = 127; row_id < 300; ++row_id)
        repeated_across_blocks.push_back(row_id);

    for (const auto type : {IPostingListCodec::Type::Bitpacking, IPostingListCodec::Type::PFor})
    {
        for (const auto & row_ids : {repeated_inside_block, repeated_across_blocks})
        {
            const String encoded = encodeSegment(type, row_ids);
            try
            {
                decodeSegment(type, encoded);
                ADD_FAILURE() << "Expected an exception for codec " << static_cast<int>(type);
            }
            catch (const Exception & e)
            {
                EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA) << e.message();
            }
        }
    }
}
