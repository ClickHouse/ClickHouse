#include <gtest/gtest.h>

#include <Common/PODArray.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>
#include <Storages/MergeTree/MergeTreeIndexTextPostingListCodec.h>

#include <roaring/roaring.hh>

#include <limits>
#include <random>

using namespace DB;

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

PostingList decodePostings(const String & encoded)
{
    PostingListCodecNone codec;
    ReadBufferFromString in(encoded);
    PostingList postings;
    PaddedPODArray<char> buffer;
    codec.decode(in, std::numeric_limits<UInt64>::max(), postings, buffer, /*coarse_shift=*/ 0);
    return postings;
}

using RowIds = std::vector<UInt32>;

/// One segment of a block-compressed posting list, as the index writer serializes it.
String encodeSegment(IPostingListCodec::Type type, const RowIds & row_ids)
{
    SegmentedPostingListCodec codec(type, 1 << 20);
    codec.append(row_ids);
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
        PostingListCodecPFor{}.decode(in, std::numeric_limits<UInt64>::max(), postings, buffer, /*coarse_shift=*/ 0);
    else
        PostingListCodecBitpacking{}.decode(in, std::numeric_limits<UInt64>::max(), postings, buffer, /*coarse_shift=*/ 0);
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
