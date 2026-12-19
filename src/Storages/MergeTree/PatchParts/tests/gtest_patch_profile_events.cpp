#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Common/ProfileEvents.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/PatchParts/PatchJoinCache.h>
#include <Storages/MergeTree/PatchParts/applyPatchesLegacy.h>

namespace ProfileEvents
{
    extern const Event PatchesReadUncompressedBytes;
    extern const Event ApplyPatchesMicroseconds;
    extern const Event ReadPatchesMicroseconds;
    extern const Event BuildPatchesMergeMicroseconds;
    extern const Event BuildPatchesJoinMicroseconds;
    extern const Event ProbePatchesJoinMicroseconds;
    extern const Event ApplyPatchMergeOnKeyMicroseconds;
    extern const Event AnalyzePatchRangesMicroseconds;
    extern const Event PatchesAcquireLockMicroseconds;
}

using namespace DB;

TEST(PatchProfileEvents, ValueTypes)
{
    EXPECT_EQ(ProfileEvents::getValueType(ProfileEvents::PatchesReadUncompressedBytes), ProfileEvents::ValueType::Bytes);

    EXPECT_EQ(ProfileEvents::getValueType(ProfileEvents::ApplyPatchesMicroseconds), ProfileEvents::ValueType::Microseconds);
    EXPECT_EQ(ProfileEvents::getValueType(ProfileEvents::ReadPatchesMicroseconds), ProfileEvents::ValueType::Microseconds);
    EXPECT_EQ(ProfileEvents::getValueType(ProfileEvents::BuildPatchesMergeMicroseconds), ProfileEvents::ValueType::Microseconds);
    EXPECT_EQ(ProfileEvents::getValueType(ProfileEvents::BuildPatchesJoinMicroseconds), ProfileEvents::ValueType::Microseconds);
    EXPECT_EQ(ProfileEvents::getValueType(ProfileEvents::ProbePatchesJoinMicroseconds), ProfileEvents::ValueType::Microseconds);
    EXPECT_EQ(ProfileEvents::getValueType(ProfileEvents::ApplyPatchMergeOnKeyMicroseconds), ProfileEvents::ValueType::Microseconds);
    EXPECT_EQ(ProfileEvents::getValueType(ProfileEvents::AnalyzePatchRangesMicroseconds), ProfileEvents::ValueType::Microseconds);
    EXPECT_EQ(ProfileEvents::getValueType(ProfileEvents::PatchesAcquireLockMicroseconds), ProfileEvents::ValueType::Microseconds);
}

TEST(PatchProfileEvents, BuildAndProbeCountersAreIsolated)
{
    constexpr size_t num_rows = 20000;

    auto make_patch_block = []()
    {
        auto bn = ColumnUInt64::create();
        auto bo = ColumnUInt64::create();
        auto dv = ColumnUInt64::create();
        auto val = ColumnUInt64::create();

        bn->reserve(num_rows / 2);
        bo->reserve(num_rows / 2);
        dv->reserve(num_rows / 2);
        val->reserve(num_rows / 2);

        for (size_t i = 0; i < num_rows; i += 2)
        {
            bn->insert(i % 4);
            bo->insert(i);
            dv->insert(10u);
            val->insert(i + 100u);
        }

        Block block;
        block.insert({std::move(bn), std::make_shared<DataTypeUInt64>(), BlockNumberColumn::name});
        block.insert({std::move(bo), std::make_shared<DataTypeUInt64>(), BlockOffsetColumn::name});
        block.insert({std::move(dv), std::make_shared<DataTypeUInt64>(), PartDataVersionColumn::name});
        block.insert({std::move(val), std::make_shared<DataTypeUInt64>(), "v"});
        return block;
    };

    auto make_main_block = []()
    {
        auto bn = ColumnUInt64::create();
        auto bo = ColumnUInt64::create();
        auto val = ColumnUInt64::create();

        bn->reserve(num_rows);
        bo->reserve(num_rows);
        val->reserve(num_rows);

        for (size_t i = 0; i < num_rows; ++i)
        {
            bn->insert(i % 4);
            bo->insert(i);
            val->insert(i);
        }

        Block block;
        block.insert({std::move(bn), std::make_shared<DataTypeUInt64>(), BlockNumberColumn::name});
        block.insert({std::move(bo), std::make_shared<DataTypeUInt64>(), BlockOffsetColumn::name});
        block.insert({std::move(val), std::make_shared<DataTypeUInt64>(), "v"});
        return block;
    };

    /// Phase 1: Building hash table increments BuildPatchesJoinMicroseconds only.
    auto entry = std::make_shared<PatchJoinCache::Entry>();
    {
        const auto build_before = ProfileEvents::global_counters[ProfileEvents::BuildPatchesJoinMicroseconds];
        const auto probe_before = ProfileEvents::global_counters[ProfileEvents::ProbePatchesJoinMicroseconds];

        entry->addBlock(make_patch_block());

        const auto build_after = ProfileEvents::global_counters[ProfileEvents::BuildPatchesJoinMicroseconds];
        const auto probe_after = ProfileEvents::global_counters[ProfileEvents::ProbePatchesJoinMicroseconds];

        EXPECT_GT(build_after, build_before);
        EXPECT_EQ(probe_after, probe_before);
    }

    /// Phase 2: Probing hash table via applyPatchesToBlockLegacy increments ProbePatchesJoinMicroseconds only.
    {
        auto join_result = std::make_shared<PatchJoinReadResult>();
        join_result->entries.push_back(entry);

        PatchPartInfoForReader patch_info;
        patch_info.mode = PatchMode::Join;
        std::vector<PatchReadResultToApply> to_apply{{patch_info, join_result, {"v"}}};

        Block main_block = make_main_block();
        Block versions_block;

        const auto build_before = ProfileEvents::global_counters[ProfileEvents::BuildPatchesJoinMicroseconds];
        const auto probe_before = ProfileEvents::global_counters[ProfileEvents::ProbePatchesJoinMicroseconds];

        applyPatchesToBlockLegacy(main_block, versions_block, to_apply, /*source_data_version=*/ 1);

        const auto build_after = ProfileEvents::global_counters[ProfileEvents::BuildPatchesJoinMicroseconds];
        const auto probe_after = ProfileEvents::global_counters[ProfileEvents::ProbePatchesJoinMicroseconds];

        EXPECT_EQ(build_after, build_before);
        EXPECT_GT(probe_after, probe_before);

        const auto & col = assert_cast<const ColumnUInt64 &>(*main_block.getByName("v").column).getData();
        ASSERT_EQ(col.size(), num_rows);
        EXPECT_EQ(col[0], 100u);
        EXPECT_EQ(col[1], 1u);
        EXPECT_EQ(col[2], 102u);
    }
}
