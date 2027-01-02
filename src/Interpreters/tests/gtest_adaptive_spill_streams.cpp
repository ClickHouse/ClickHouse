#include <gtest/gtest.h>

#include <Common/Exception.h>
#include <Common/PartitionedRecordBuffer.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Disks/SingleDiskVolume.h>
#include <Disks/tests/gtest_disk.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveSpillStreams.h>
#include <Interpreters/AdaptiveAggregation/SpilledGroupRecord.h>
#include <Interpreters/AdaptiveAggregation/StagedRecords.h>
#include <Interpreters/AggregatedDataVariants.h>
#include <Interpreters/TemporaryDataOnDisk.h>

#include <exception>
#include <optional>
#include <random>
#include <string>
#include <string_view>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
extern const int CORRUPTED_DATA;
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

    /// The byte after the narrow key selects one of two sub-tables.
    using NullableMethod = decltype(AggregatedDataVariants::nullable_keys128_split_two_level)::element_type;
    const auto nullable_key = stagedKeyRecordFormat<NullableMethod, /*with_count=*/false>(sizeof(UInt128), true);
    const SpilledGroupRecord nullable_format{nullable_key, {/*with_rank=*/false}};
    const std::string narrow(sizeof(UInt128), '\0');
    EXPECT_NO_THROW((void)nullable_format.checkedEnd(narrow + '\0' + '\0'));
    EXPECT_NO_THROW((void)nullable_format.checkedEnd(narrow + '\1' + '\0'));
    EXPECT_THROW((void)nullable_format.checkedEnd(narrow + '\2' + '\0'), DB::Exception);
}

TEST(AdaptiveSpillStreams, RejectsMalformedStagedRecords)
{
    const auto expect_corrupted = [](const std::string & what, auto && read, const std::string & problem = "Truncated record")
    {
        try
        {
            read();
            ADD_FAILURE() << what << " was accepted";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::CORRUPTED_DATA) << what;
            EXPECT_EQ(e.message(), problem + " in an adaptive aggregation spill block") << what;
        }
    };
    const std::string key(sizeof(UInt64), '\0');

    using StringMethod = decltype(AggregatedDataVariants::key_packed_string_two_level)::element_type;
    const auto string_key = stagedKeyRecordFormat<StringMethod, /*with_count=*/false>(0, false);
    const std::string hash(decltype(string_key)::count_offset, '\0');
    EXPECT_NO_THROW(checkStagedRecords(string_key, hash + "\x01x" + hash + "\x02xy"));
    expect_corrupted("A key past the end", [&] { checkStagedRecords(string_key, hash + "\x01x" + hash + "\x03xy"); });

    using PackedMethod = decltype(AggregatedDataVariants::keys32_packed_string_two_level)::element_type;
    const auto packed_count = stagedKeyRecordFormat<PackedMethod, /*with_count=*/true>(sizeof(UInt16), false);
    /// A count of 1 with the flag of a non-empty string, the hash, the size of the string, two bytes of packed values.
    const std::string packed_lead = "\x03" + std::string(StagedHash<UInt32>::bytes, '\0');
    EXPECT_NO_THROW(checkStagedRecords(packed_count, packed_lead + "\x01" + "kkx"));
    expect_corrupted("A string of a key past the end", [&] { checkStagedRecords(packed_count, packed_lead + "\x02" + "kkx"); });

    using NumberMethod = decltype(AggregatedDataVariants::key64_two_level)::element_type;
    const auto number_key = stagedKeyRecordFormat<NumberMethod, /*with_count=*/false>(sizeof(UInt64), false);
    EXPECT_NO_THROW(checkStagedRecords(number_key, key + key));
    expect_corrupted("A part of a fixed-size record", [&] { checkStagedRecords(number_key, key + key + "x"); });

    /// The byte after the narrow key selects one of two sub-tables.
    using NullableMethod = decltype(AggregatedDataVariants::nullable_keys128_split_two_level)::element_type;
    const std::string narrow(sizeof(UInt128), '\0');
    const auto nullable_key = stagedKeyRecordFormat<NullableMethod, /*with_count=*/false>(sizeof(UInt128), true);
    EXPECT_NO_THROW(checkStagedRecords(nullable_key, narrow + '\0' + narrow + '\1'));
    expect_corrupted("A null flag of 2", [&] { checkStagedRecords(nullable_key, narrow + '\0' + narrow + '\2'); }, "Invalid key");
    const auto nullable_count = stagedKeyRecordFormat<NullableMethod, /*with_count=*/true>(sizeof(UInt128), true);
    EXPECT_NO_THROW(checkStagedRecords(nullable_count, '\5' + narrow + '\1'));
    expect_corrupted("A null flag of 255", [&] { checkStagedRecords(nullable_count, '\5' + narrow + '\xff'); }, "Invalid key");

    const auto number = DB::make_intrusive<DataTypeUInt64>();
    const auto string = DB::make_intrusive<DataTypeString>();
    const auto build_layout = [](const Block & header, const ColumnNumbersList & positions, std::span<const std::optional<size_t>> slots)
    {
        return AdaptiveArgumentLayout::build(header, {0}, positions, /*with_multiplicity=*/false, /*key_is_fixed_width=*/true, slots, {});
    };

    const auto strings = build_layout({{number, "k"}, {string, "s"}}, {{1}}, {});
    const StagedFixedKeyStringArgumentRecord<UInt64, StagedMultiplicity::from_layout, NoStagedRecordSlots> string_argument(*strings, key.size());
    EXPECT_NO_THROW(checkStagedRecords(string_argument, key + "\x01x"));
    expect_corrupted("A `String` argument past the end", [&] { checkStagedRecords(string_argument, key + "\x02x"); });

    const StagedFixedKeyStringArgumentRecord<NullableFixedKey<UInt128>, StagedMultiplicity::from_layout, NoStagedRecordSlots> nullable_argument(
        *strings, sizeof(UInt128) + 1);
    EXPECT_NO_THROW(checkStagedRecords(nullable_argument, narrow + '\1' + "\x01x"));
    expect_corrupted("A null flag of 2 before an argument", [&] { checkStagedRecords(nullable_argument, narrow + '\2' + "\x01x"); }, "Invalid key");

    /// The record stores its size, because an `Array` follows the key: an empty one, and then a `String`.
    const auto general = build_layout({{number, "k"}, {DB::make_intrusive<DataTypeArray>(number), "a"}, {string, "s"}}, {{1}, {2}}, {});
    const StagedFixedKeyGeneralArgumentRecord<UInt64, StagedMultiplicity::from_layout, NoStagedRecordSlots> sized(*general, key.size());
    const auto sized_record = [&](UInt32 size, const std::string & value)
    {
        return std::string(reinterpret_cast<const char *>(&size), sizeof(size)) + key + std::string(sizeof(UInt64), '\0') + value;
    };
    constexpr UInt32 key_end = sizeof(UInt32) + sizeof(UInt64);
    constexpr UInt32 record_size = key_end + sizeof(UInt64) + 2;
    const auto read_arguments = [&](const std::string & record)
    {
        checkStagedRecords(sized, record);
        StagedVariableArgumentsReader(*general, /*records=*/1).read(sized, record.data());
    };
    EXPECT_NO_THROW(read_arguments(sized_record(record_size, "\x01x")));
    for (const UInt32 size : {0U, key_end - 1})
        expect_corrupted("A stored size of " + std::to_string(size), [&] { checkStagedRecords(sized, sized_record(size, "\x01x")); }, "Invalid record size");
    expect_corrupted("A stored size past the end", [&] { checkStagedRecords(sized, sized_record(record_size + 1, "\x01x")); });
    EXPECT_NO_THROW(checkStagedRecords(sized, sized_record(record_size, "\x02x")));
    expect_corrupted("A `String` past the end of its record", [&] { read_arguments(sized_record(record_size, "\x02x")); });

    /// `min(t), max(t)`: the argument, the divergence byte, the key, and the slot field if the byte is 1.
    const std::vector<std::optional<size_t>> slots{0, 1};
    const auto sharing = build_layout({{number, "k"}, {number, "t"}}, {{1}, {1}}, slots);
    const StagedFixedKeyFixedArgumentRecord<UInt64, StagedMultiplicity::from_layout> diverging(*sharing, key.size());
    const std::string field(sizeof(UInt64), '\0');
    EXPECT_NO_THROW(checkStagedRecords(diverging, field + '\0' + key));
    EXPECT_NO_THROW(checkStagedRecords(diverging, field + '\1' + key + field));
    expect_corrupted("A slot field past the end", [&] { checkStagedRecords(diverging, field + '\1' + key); });
    expect_corrupted("An unknown divergence byte", [&] { checkStagedRecords(diverging, field + '\2' + key + field); }, "Invalid divergence byte");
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
