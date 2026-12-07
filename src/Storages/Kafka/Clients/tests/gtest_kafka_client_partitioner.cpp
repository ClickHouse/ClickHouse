#include <Storages/Kafka/Clients/Partitioner.h>

#include <Storages/Kafka/Clients/Error.h>

#include <gtest/gtest.h>

#include <base/types.h>

#include <optional>
#include <string_view>

using DB::Kafka::RecordBytes;
using DB::Kafka::choosePartition;
using DB::Kafka::crc32;
using DB::Kafka::fnv1a;
using DB::Kafka::PartitionerType;
using DB::Kafka::tryParsePartitionerType;
using DB::Kafka::murmur2;
using DB::Kafka::partitionForKey;
using DB::Kafka::StickyPartitioner;

TEST(KafkaClientPartitioner, Murmur2GoldenVectors)
{
    /// Golden vectors from unittest_murmur2 in
    /// contrib/librdkafka/src/rdmurmur2.c:125-155, which match the Apache
    /// Kafka Java client's Utils.murmur2. The contrib table stores the *raw*
    /// murmur2 value cast to int32_t - not the Java toPositive
    /// (& 0x7fffffff) value: the assert at rdmurmur2.c:161 compares
    /// `(int32_t)h`, and several entries (0xd067cf64, ...) have the sign bit
    /// set. So we compare against the full 32-bit hash. The contrib NULL entry
    /// equals the "" entry (both hash zero-length input), so the empty-string
    /// vector below covers it.
    EXPECT_EQ(murmur2("kafka"), 0xd067cf64u);
    EXPECT_EQ(murmur2("giberish123456789"), 0x8f552b0cu);
    /// "1234" at offsets 0..3: contrib uses these to exercise unaligned reads.
    EXPECT_EQ(murmur2("1234"), 0x9fc97b14u);
    EXPECT_EQ(murmur2("234"), 0xe7c009cau);
    EXPECT_EQ(murmur2("34"), 0x873930dau);
    EXPECT_EQ(murmur2("4"), 0x5a4b5ca1u);
    /// "PreAmbleWillBeRemoved,ThePrePartThatIs" at offsets 0..3, same idea.
    EXPECT_EQ(murmur2("PreAmbleWillBeRemoved,ThePrePartThatIs"), 0x78424f1cu);
    EXPECT_EQ(murmur2("reAmbleWillBeRemoved,ThePrePartThatIs"), 0x4a62b377u);
    EXPECT_EQ(murmur2("eAmbleWillBeRemoved,ThePrePartThatIs"), 0xe0e4e09eu);
    EXPECT_EQ(murmur2("AmbleWillBeRemoved,ThePrePartThatIs"), 0x62b8b43fu);
    EXPECT_EQ(murmur2(""), 0x106e08d9u);
}

TEST(KafkaClientPartitioner, PartitionForKeyIsStable)
{
    const Int32 first = partitionForKey("kafka", 12);
    for (int i = 0; i < 100; ++i)
        EXPECT_EQ(partitionForKey("kafka", 12), first);

    /// Known vector: murmur2("kafka") == 0xd067cf64 (rdmurmur2.c:143), so the
    /// partition at count 12 is toPositive(0xd067cf64) % 12.
    EXPECT_EQ(first, static_cast<Int32>(0xd067cf64u & 0x7fffffff) % 12);
    EXPECT_EQ(first, 4);
}

TEST(KafkaClientPartitioner, PartitionForKeyRange)
{
    const std::string_view keys[]
        = {"kafka",
           "giberish123456789",
           "",
           "4",
           std::string_view("a\0b\0c", 5),
           "PreAmbleWillBeRemoved,ThePrePartThatIs"};
    const Int32 counts[] = {1, 2, 3, 7, 12, 100};

    for (const auto & key : keys)
    {
        for (Int32 count : counts)
        {
            const Int32 partition = partitionForKey(key, count);
            EXPECT_GE(partition, 0);
            EXPECT_LT(partition, count);
        }
    }
}

TEST(KafkaClientPartitioner, StickyStaysUntilReset)
{
    StickyPartitioner sticky;

    const Int32 chosen = sticky.partition(16);
    EXPECT_GE(chosen, 0);
    EXPECT_LT(chosen, 16);
    for (int i = 0; i < 100; ++i)
        EXPECT_EQ(sticky.partition(16), chosen);

    /// After reset() a fresh partition is picked; it may legitimately be the
    /// same one, so assert only the range and the renewed stickiness.
    sticky.reset();
    const Int32 re_chosen = sticky.partition(16);
    EXPECT_GE(re_chosen, 0);
    EXPECT_LT(re_chosen, 16);
    for (int i = 0; i < 100; ++i)
        EXPECT_EQ(sticky.partition(16), re_chosen);

    /// A partition count change re-picks into the new range.
    const Int32 shrunk = sticky.partition(4);
    EXPECT_GE(shrunk, 0);
    EXPECT_LT(shrunk, 4);
    for (int i = 0; i < 100; ++i)
        EXPECT_EQ(sticky.partition(4), shrunk);
}

TEST(KafkaClientPartitioner, InvalidCountThrows)
{
    try
    {
        partitionForKey("key", 0);
        FAIL() << "Expected DB::Kafka::Exception for partition count 0";
    }
    catch (const DB::Kafka::Exception & e)
    {
        EXPECT_EQ(e.getKind(), DB::Kafka::ErrorKind::Config);
    }

    try
    {
        StickyPartitioner sticky;
        sticky.partition(-1);
        FAIL() << "Expected DB::Kafka::Exception for partition count -1";
    }
    catch (const DB::Kafka::Exception & e)
    {
        EXPECT_EQ(e.getKind(), DB::Kafka::ErrorKind::Config);
    }
}

TEST(KafkaClientPartitioner, CRC32GoldenVectors)
{
    /// The check value of CRC-32/ISO-HDLC, the one of zlib and of librdkafka's `rd_crc32`.
    EXPECT_EQ(crc32("123456789"), 0xcbf43926u);
    EXPECT_EQ(crc32(""), 0u);
    EXPECT_EQ(crc32("a"), 0xe8b7be43u);
    EXPECT_EQ(crc32("The quick brown fox jumps over the lazy dog"), 0x414fa339u);
}

TEST(KafkaClientPartitioner, FNV1AGoldenVectors)
{
    /// The vectors of librdkafka's own unit test (`unittest_fnv1a`), which come from the Sarama client.
    EXPECT_EQ(fnv1a("kafka"), 0xd33c4e1u);
    EXPECT_EQ(fnv1a("giberish123456789"), 0x77a58295u);
    EXPECT_EQ(fnv1a("1234"), 0x23bdd03u);
    EXPECT_EQ(fnv1a("234"), 0x2dea3cd2u);
    EXPECT_EQ(fnv1a("34"), 0x740fa83eu);
    EXPECT_EQ(fnv1a("4"), 0x310ca263u);
    EXPECT_EQ(fnv1a("PreAmbleWillBeRemoved,ThePrePartThatIs"), 0x65cbd69cu);
    EXPECT_EQ(fnv1a("reAmbleWillBeRemoved,ThePrePartThatIs"), 0x6e49c79au);
    EXPECT_EQ(fnv1a("eAmbleWillBeRemoved,ThePrePartThatIs"), 0x69eed356u);
    EXPECT_EQ(fnv1a("AmbleWillBeRemoved,ThePrePartThatIs"), 0x6abcc023u);
    EXPECT_EQ(fnv1a(""), 0x7ee3623bu);
}

TEST(KafkaClientPartitioner, PartitionerNames)
{
    EXPECT_EQ(tryParsePartitionerType("consistent_random"), PartitionerType::ConsistentRandom);
    EXPECT_EQ(tryParsePartitionerType("consistent"), PartitionerType::Consistent);
    EXPECT_EQ(tryParsePartitionerType("murmur2_random"), PartitionerType::Murmur2Random);
    EXPECT_EQ(tryParsePartitionerType("murmur2"), PartitionerType::Murmur2);
    EXPECT_EQ(tryParsePartitionerType("fnv1a_random"), PartitionerType::FNV1ARandom);
    EXPECT_EQ(tryParsePartitionerType("fnv1a"), PartitionerType::FNV1A);
    EXPECT_EQ(tryParsePartitionerType("random"), PartitionerType::Random);
    EXPECT_FALSE(tryParsePartitionerType("round_robin").has_value());
    EXPECT_FALSE(tryParsePartitionerType("").has_value());
}

TEST(KafkaClientPartitioner, ChoosePartition)
{
    constexpr Int32 count = 12;
    const std::optional<RecordBytes> no_key;
    const std::optional<RecordBytes> empty_key = RecordBytes{};
    const std::optional<RecordBytes> key = RecordBytes{"kafka"};

    /// A record without a key goes to the sticky partition for the partitioners with the `_random` suffix.
    for (const auto type : {PartitionerType::ConsistentRandom, PartitionerType::Murmur2Random, PartitionerType::FNV1ARandom})
        EXPECT_FALSE(choosePartition(type, no_key, count).has_value());

    /// The partitioners without the suffix hash it as a record with an empty key, as librdkafka does:
    /// the partition does not change from one record to another and from one `INSERT` to another.
    EXPECT_EQ(choosePartition(PartitionerType::Consistent, no_key, count), 0);
    EXPECT_EQ(choosePartition(PartitionerType::Murmur2, no_key, count), partitionForKey("", count));
    EXPECT_EQ(choosePartition(PartitionerType::FNV1A, no_key, count), static_cast<Int32>(0x7ee3623bu % count));

    /// An empty key is a key, except for the default partitioner of librdkafka.
    EXPECT_FALSE(choosePartition(PartitionerType::ConsistentRandom, empty_key, count).has_value());
    EXPECT_EQ(choosePartition(PartitionerType::Consistent, empty_key, count), 0);
    EXPECT_EQ(choosePartition(PartitionerType::Murmur2, empty_key, count), partitionForKey("", count));
    EXPECT_EQ(choosePartition(PartitionerType::FNV1A, empty_key, count), static_cast<Int32>(0x7ee3623bu % count));

    EXPECT_EQ(choosePartition(PartitionerType::ConsistentRandom, key, count), static_cast<Int32>(crc32("kafka") % count));
    EXPECT_EQ(choosePartition(PartitionerType::Consistent, key, count), static_cast<Int32>(crc32("kafka") % count));
    EXPECT_EQ(choosePartition(PartitionerType::Murmur2Random, key, count), 4);
    EXPECT_EQ(choosePartition(PartitionerType::Murmur2, key, count), 4);
    EXPECT_EQ(choosePartition(PartitionerType::FNV1ARandom, key, count), static_cast<Int32>(0xd33c4e1u % count));
    EXPECT_EQ(choosePartition(PartitionerType::FNV1A, key, count), static_cast<Int32>(0xd33c4e1u % count));

    for (int i = 0; i < 100; ++i)
    {
        const auto partition = choosePartition(PartitionerType::Random, i % 2 ? key : no_key, count);
        ASSERT_TRUE(partition.has_value());
        EXPECT_GE(*partition, 0);
        EXPECT_LT(*partition, count);
    }

    EXPECT_THROW(choosePartition(PartitionerType::Consistent, key, 0), DB::Kafka::Exception);
}
