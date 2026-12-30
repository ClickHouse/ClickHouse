#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/PartitionedRecordBuffer.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/tests/gtest_disk.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveSpillStreams.h>
#include <Interpreters/AdaptiveAggregation/SpilledGroupRecord.h>
#include <Interpreters/AggregatedDataVariants.h>
#include <Interpreters/TemporaryDataOnDisk.h>

#include <exception>
#include <random>
#include <string>
#include <string_view>

using namespace DB;

namespace DB::ErrorCodes
{
extern const int TOO_MANY_ROWS_OR_BYTES;
}

TEST(AdaptiveSpillStreams, RejectsTruncatedGroupRecords)
{
    using Method = decltype(AggregatedDataVariants::key64_two_level)::element_type;
    const auto fixed_key = stagedKeyRecordFormat<Method, /*with_count=*/false>(sizeof(UInt64), false);
    const SpilledGroupRecord format{fixed_key, {/*with_rank=*/false}};
    const std::string key(sizeof(UInt64), '\0');
    const std::string group = key + '\0';
    EXPECT_EQ(format.checkedEnd(group), group.data() + group.size());
    EXPECT_THROW((void)format.checkedEnd("x"), DB::Exception);
    EXPECT_THROW((void)format.checkedEnd(key + "\xff"), DB::Exception);

    /// The state claims 128 MiB but has only four bytes. The NULL group omits the key.
    constexpr size_t lead = (128U << 20) << 1;
    std::string states(stagedUIntBytes(lead) + 4, '\0');
    writeStagedUInt(states.data(), lead);
    EXPECT_THROW((void)format.checkedEnd(key + states), DB::Exception);
    EXPECT_THROW((void)format.checkedEnd(states, /*null_group=*/true), DB::Exception);
    EXPECT_THROW((void)format.checkedEnd(group + group, /*null_group=*/false, /*streamed=*/true), DB::Exception);

    /// The rank must end inside its own field even when more bytes follow in the block.
    const SpilledGroupRecord ranked{fixed_key, {/*with_rank=*/true}};
    EXPECT_THROW((void)ranked.checkedEnd(key + "\x02\x80" + group), DB::Exception);

    using StringMethod = decltype(AggregatedDataVariants::key_packed_string_two_level)::element_type;
    const auto string_key = stagedKeyRecordFormat<StringMethod, /*with_count=*/false>(0, false);
    const SpilledGroupRecord string_format{string_key, {/*with_rank=*/false}};
    std::string truncated(decltype(string_key)::bytesForKey(2, 0) - 1, '\0');
    decltype(string_key)::writeHeader(truncated.data(), /*routing_hash=*/0, /*key_size=*/2, /*count=*/0);
    EXPECT_THROW((void)string_format.checkedEnd(truncated), DB::Exception);

    using PackedMethod = decltype(AggregatedDataVariants::keys32_packed_string_two_level)::element_type;
    const auto packed_key = stagedKeyRecordFormat<PackedMethod, /*with_count=*/false>(sizeof(UInt16), false);
    const SpilledGroupRecord packed_format{packed_key, {/*with_rank=*/false}};
    EXPECT_THROW((void)packed_format.checkedEnd("\x01"), DB::Exception);
}

/// Exercise full-width hashes even on platforms where string keys use a 32-bit CRC.
TEST(AdaptiveSpillStreams, RestoresFullHashFromPartition)
{
    using Record = StagedByteKeyRecord<std::string_view, StagedHash<UInt64>, /*with_count=*/false>;
    std::string record(Record::bytesForKey(0, 0), '\0');
    ASSERT_EQ(record.size(), 8);
    for (size_t bucket = 0; bucket < ADAPTIVE_AGGREGATION_NUM_BUCKETS; ++bucket)
    {
        const UInt64 hash = 0x1234567800abcdefULL | (bucket << 24);
        Record::writeHeader(record.data(), hash, /*key_size=*/0, /*count=*/0);
        EXPECT_EQ(Record::routingHash(record.data(), bucket), hash);
    }
}

/// The limit on temporary data breaks the stream in the middle of the first append. The next append to the same
/// partition must rethrow that exception instead of writing to the canceled stream.
TEST(AdaptiveSpillStreams, AppendAfterBrokenWriteRethrowsItsError)
{
    auto disk = createDisk("adaptive_spill_streams");
    TemporaryDataOnDiskSettings settings;
    settings.max_size_on_disk = 4096;
    settings.buffer_size = 1024;
    auto scope = std::make_shared<TemporaryDataOnDiskScope>(settings, std::make_shared<SingleDiskVolume>("temporary", disk));

    /// Random records do not compress, so one append writes more than the limit.
    PartitionedRecordBuffer records(/*num_partitions_=*/1, /*partitions_per_group_=*/1);
    /// NOLINTNEXTLINE(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp) a fixed seed keeps the records reproducible
    std::mt19937_64 rng(42);
    for (size_t i = 0; i < 16; ++i)
    {
        char * record = records.append(0, 1000);
        for (size_t j = 0; j < 1000; ++j)
            record[j] = static_cast<char>(rng());
    }
    records.finishAppending();

    {
        AdaptiveSpillStreams streams(/*partitions=*/1, scope, /*max_bytes_before_external_group_by=*/0);
        auto append = [&]() -> std::exception_ptr
        {
            AdaptiveSpillStreams::Writer writer(streams, /*bytes=*/0, /*min_free_disk_space_=*/0);
            try
            {
                writer.appendStagedRecords(/*partition=*/0, records);
            }
            catch (...)
            {
                return std::current_exception();
            }
            return nullptr;
        };

        auto first = append();
        ASSERT_TRUE(first);
        EXPECT_EQ(getExceptionErrorCode(first), ErrorCodes::TOO_MANY_ROWS_OR_BYTES) << getExceptionMessage(first, false);

        auto second = append();
        ASSERT_TRUE(second);
        EXPECT_EQ(getExceptionErrorCode(second), ErrorCodes::TOO_MANY_ROWS_OR_BYTES) << getExceptionMessage(second, false);
        EXPECT_EQ(second, first);
    }

    scope.reset();
    destroyDisk(disk);
}
