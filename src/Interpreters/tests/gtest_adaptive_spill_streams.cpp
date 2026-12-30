#include <gtest/gtest.h>

#include <base/unaligned.h>
#include <Common/Exception.h>
#include <Common/PartitionedRecordBuffer.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/tests/gtest_disk.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveSpillStreams.h>
#include <Interpreters/AdaptiveAggregation/MergeTable.h>
#include <Interpreters/AdaptiveAggregation/SpilledGroupRecord.h>
#include <Interpreters/AggregatedDataVariants.h>
#include <Interpreters/TemporaryDataOnDisk.h>

#include <exception>
#include <random>
#include <string>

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
    const std::string hash(sizeof(decltype(string_key)::StoredHash), '\0');
    EXPECT_THROW((void)string_format.checkedEnd(hash + "\x02x"), DB::Exception);

    using PackedMethod = decltype(AggregatedDataVariants::keys32_packed_string_two_level)::element_type;
    const auto packed_key = stagedKeyRecordFormat<PackedMethod, /*with_count=*/false>(sizeof(UInt16), false);
    const SpilledGroupRecord packed_format{packed_key, {/*with_rank=*/false}};
    EXPECT_THROW((void)packed_format.checkedEnd("\x01"), DB::Exception);
}

TEST(AdaptiveSpillStreams, RejectsKeysOutsideTheSpilledRangeOrPartition)
{
    struct All
    {
        static bool takes(UInt64) { return true; }
    };

    const All all;
    const AdaptiveKeyRange keys{1, 4095};
    const auto layout = AdaptivePartitionLayout::forProducers(1, 0, false);
    const StagedFixedKeyRecord<UInt64, true> staged(sizeof(UInt64));
    const SpilledGroupRecord group{StagedFixedKeyRecord<UInt64, false>(sizeof(UInt64)), {/*with_rank=*/false}};
    const SpilledGroupStates states{.bytes = "\x01"};

    for (const UInt64 key : {keys.max, UInt64{0}, UInt64{1} << 63})
    {
        const UInt64 hash = HashCRC32<UInt64>{}(key);
        const size_t partition = layout.partitionOf(hash);
        const AdaptiveRangeSpillFilter filter{all, keys, layout, partition};

        std::string staged_record(staged.bytesForKey(sizeof(key), 1), '\0');
        unalignedStore<UInt64>(decltype(staged)::writeHeader(staged_record.data(), hash, sizeof(key), 1), key);
        std::string group_record(group.bytesFor(key, states), '\0');
        group.write(group_record.data(), key, hash, states);

        if (key == keys.max)
        {
            EXPECT_TRUE(filter.takes(staged, staged_record.data(), hash));
            EXPECT_TRUE(filter.takes(group, group_record.data(), hash));
            const AdaptiveRangeSpillFilter other{all, keys, layout, partition ^ 1};
            EXPECT_THROW((void)other.takes(staged, staged_record.data(), hash), DB::Exception);
            EXPECT_THROW((void)other.takes(group, group_record.data(), hash), DB::Exception);
        }
        else
        {
            EXPECT_THROW((void)filter.takes(staged, staged_record.data(), hash), DB::Exception);
            EXPECT_THROW((void)filter.takes(group, group_record.data(), hash), DB::Exception);
        }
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
