#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <IO/ConcatReadBuffer.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Storages/MergeTree/MergeTreeIndexText.h>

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

PostingsSerialization makeSerialization()
{
    /// A posting list without the `IsCompressed` flag never consults the codec.
    return PostingsSerialization(nullptr);
}

/// The whole payload is in the buffer, so `deserialize` deserializes it in place.
PostingList decodePostingsInPlace(const String & encoded)
{
    auto serialization = makeSerialization();
    ReadBufferFromString in(encoded);
    return *serialization.deserialize(in, /*header=*/ 0, /*cardinality=*/ 0);
}

/// The payload spans two buffers, so `deserialize` copies it out before deserializing.
PostingList decodePostingsAcrossBuffers(const String & encoded)
{
    auto serialization = makeSerialization();
    size_t split_at = encoded.size() / 2;
    ReadBufferFromMemory head(encoded.data(), split_at);
    ReadBufferFromMemory tail(encoded.data() + split_at, encoded.size() - split_at);
    ConcatReadBuffer in(head, tail);
    return *serialization.deserialize(in, /*header=*/ 0, /*cardinality=*/ 0);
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
        const String encoded = encodePostingsPayload(serializePostings(postings));

        auto decoded_in_place = decodePostingsInPlace(encoded);
        EXPECT_EQ(decoded_in_place.cardinality(), postings.cardinality());
        EXPECT_TRUE(decoded_in_place == postings);

        auto decoded_across_buffers = decodePostingsAcrossBuffers(encoded);
        EXPECT_EQ(decoded_across_buffers.cardinality(), postings.cardinality());
        EXPECT_TRUE(decoded_across_buffers == postings);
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
        const String encoded = encodePostingsPayload(payload.substr(0, size));
        EXPECT_THROW(decodePostingsInPlace(encoded), std::exception) << "size = " << size;
        EXPECT_THROW(decodePostingsAcrossBuffers(encoded), std::exception) << "size = " << size;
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

        for (bool in_place : {false, true})
        {
            try
            {
                if (in_place)
                    decodePostingsInPlace(encoded);
                else
                    decodePostingsAcrossBuffers(encoded);

                ADD_FAILURE() << "Expected CORRUPTED_DATA for " << name;
            }
            catch (const Exception & e)
            {
                EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA) << name << ": " << e.message();
            }
        }
    }
}
