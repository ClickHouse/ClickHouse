#include <gtest/gtest.h>

#include <Columns/ColumnsNumber.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/MergeTree/MergeTreeVirtualColumns.h>
#include <Storages/MergeTree/PatchParts/MergeTreePatchReader.h>
#include <Storages/MergeTree/PatchParts/PatchJoinCache.h>
#include <Storages/MergeTree/PatchParts/applyPatchesLegacy.h>

using namespace DB;

namespace
{

Block makePatchBlock(const std::vector<UInt64> & block_numbers, const std::vector<UInt64> & block_offsets, const std::vector<UInt64> & versions, const std::vector<UInt64> & values)
{
    auto bn = ColumnUInt64::create();
    auto bo = ColumnUInt64::create();
    auto dv = ColumnUInt64::create();
    auto val = ColumnUInt64::create();

    for (size_t i = 0; i < block_numbers.size(); ++i)
    {
        bn->insert(block_numbers[i]);
        bo->insert(block_offsets[i]);
        dv->insert(versions[i]);
        val->insert(values[i]);
    }

    Block block;
    block.insert({std::move(bn), std::make_shared<DataTypeUInt64>(), BlockNumberColumn::name});
    block.insert({std::move(bo), std::make_shared<DataTypeUInt64>(), BlockOffsetColumn::name});
    block.insert({std::move(dv), std::make_shared<DataTypeUInt64>(), PartDataVersionColumn::name});
    block.insert({std::move(val), std::make_shared<DataTypeUInt64>(), "v"});
    return block;
}

Block makeMainBlock(const std::vector<UInt64> & block_numbers, const std::vector<UInt64> & block_offsets, const std::vector<UInt64> & values)
{
    auto bn = ColumnUInt64::create();
    auto bo = ColumnUInt64::create();
    auto val = ColumnUInt64::create();

    for (size_t i = 0; i < block_numbers.size(); ++i)
    {
        bn->insert(block_numbers[i]);
        bo->insert(block_offsets[i]);
        val->insert(values[i]);
    }

    Block block;
    block.insert({std::move(bn), std::make_shared<DataTypeUInt64>(), BlockNumberColumn::name});
    block.insert({std::move(bo), std::make_shared<DataTypeUInt64>(), BlockOffsetColumn::name});
    block.insert({std::move(val), std::make_shared<DataTypeUInt64>(), "v"});
    return block;
}

}

/// Verifies that `MergeTreePatchReaderJoin::ReturnedEntriesTracker` emits each
/// `PatchJoinCache::Entry` at most once per `MergeTreeReadersChain` (even when
/// subsequent blocks load new mark ranges into the same bucket entry), and resets
/// when `last_read_patch == nullptr` (e.g. reader reuse across tasks).
TEST(PatchJoinReader, DeduplicatesEntriesAndResetsOnNewChain)
{
    auto entry_a = std::make_shared<PatchJoinCache::Entry>();
    auto entry_b = std::make_shared<PatchJoinCache::Entry>();

    MergeTreePatchReaderJoin::ReturnedEntriesTracker tracker;

    /// First call in a fresh chain returns entry_a.
    auto res1 = tracker.collectNewEntries({entry_a}, /*last_read_patch=*/ nullptr);
    ASSERT_NE(res1, nullptr);
    const auto & join_res1 = typeid_cast<const PatchJoinReadResult &>(*res1);
    ASSERT_EQ(join_res1.entries.size(), 1u);
    EXPECT_EQ(join_res1.entries[0].get(), entry_a.get());

    /// Subsequent call in the same chain returning only entry_a (after another range
    /// was loaded into entry_a in place) must be deduplicated and return nullptr.
    auto res2 = tracker.collectNewEntries({entry_a}, res1.get());
    EXPECT_EQ(res2, nullptr);

    /// Subsequent call returning both already-seen entry_a and new entry_b must emit only entry_b.
    auto res3 = tracker.collectNewEntries({entry_a, entry_b}, res1.get());
    ASSERT_NE(res3, nullptr);
    const auto & join_res3 = typeid_cast<const PatchJoinReadResult &>(*res3);
    ASSERT_EQ(join_res3.entries.size(), 1u);
    EXPECT_EQ(join_res3.entries[0].get(), entry_b.get());

    /// Repeating both in the same chain yields nullptr.
    EXPECT_EQ(tracker.collectNewEntries({entry_a, entry_b}, res3.get()), nullptr);

    /// Starting a new chain (`last_read_patch == nullptr`, as in reader reuse across
    /// `MergeTreeReadTask`s) resets the tracker so both entries are emitted again.
    auto res4 = tracker.collectNewEntries({entry_a, entry_b}, /*last_read_patch=*/ nullptr);
    ASSERT_NE(res4, nullptr);
    const auto & join_res4 = typeid_cast<const PatchJoinReadResult &>(*res4);
    ASSERT_EQ(join_res4.entries.size(), 2u);
    EXPECT_EQ(join_res4.entries[0].get(), entry_a.get());
    EXPECT_EQ(join_res4.entries[1].get(), entry_b.get());

    /// Calling `reset()` explicitly (as at the start of `readPatches` when `last_read_patch == nullptr`)
    /// also clears tracked entries even if a subsequent call passes a non-null pointer.
    tracker.reset();
    auto res5 = tracker.collectNewEntries({entry_a}, res4.get());
    ASSERT_NE(res5, nullptr);
    const auto & join_res5 = typeid_cast<const PatchJoinReadResult &>(*res5);
    ASSERT_EQ(join_res5.entries.size(), 1u);
    EXPECT_EQ(join_res5.entries[0].get(), entry_a.get());
}

/// Verifies that in-place loading of additional ranges into a deduplicated entry
/// applies all updates to matching blocks and leaves non-matching blocks untouched.
TEST(PatchJoinReader, InPlaceEntryUpdateAndZeroMatchBlock)
{
    auto entry = std::make_shared<PatchJoinCache::Entry>();
    entry->addBlock(makePatchBlock({1, 1}, {0, 2}, {10, 10}, {100, 300}));

    MergeTreePatchReaderJoin::ReturnedEntriesTracker tracker;
    auto first_res = tracker.collectNewEntries({entry}, /*last_read_patch=*/ nullptr);
    ASSERT_NE(first_res, nullptr);

    /// Simulate a second range being populated into the same bucket entry in place.
    entry->addBlock(makePatchBlock({2, 1}, {1, 2}, {10, 20}, {200, 350}));
    EXPECT_EQ(tracker.collectNewEntries({entry}, first_res.get()), nullptr);

    PatchPartInfoForReader patch_info;
    patch_info.mode = PatchMode::Join;
    std::vector<PatchReadResultToApply> to_apply{{patch_info, first_res, {"v"}}};

    /// 0-match block strictly within [min_block, max_block] must remain untouched
    /// and leave versions_block empty (skipping apply work).
    {
        Block zero_match_block = makeMainBlock({1, 2}, {1, 0}, {11, 22});
        Block versions_block;
        applyPatchesToBlockLegacy(zero_match_block, versions_block, to_apply, /*source_data_version=*/ 1);

        EXPECT_EQ(versions_block.columns(), 0u);
        const auto & col = assert_cast<const ColumnUInt64 &>(*zero_match_block.getByName("v").column).getData();
        ASSERT_EQ(col.size(), 2u);
        EXPECT_EQ(col[0], 11u);
        EXPECT_EQ(col[1], 22u);
    }

    /// Matching block sees updates from both ranges loaded into the single deduplicated entry,
    /// with higher data version (20 > 10) winning on (block=1, offset=2).
    {
        Block main_block = makeMainBlock({1, 1, 2}, {0, 2, 1}, {1, 2, 3});
        Block versions_block;
        applyPatchesToBlockLegacy(main_block, versions_block, to_apply, /*source_data_version=*/ 1);

        const auto & col = assert_cast<const ColumnUInt64 &>(*main_block.getByName("v").column).getData();
        ASSERT_EQ(col.size(), 3u);
        EXPECT_EQ(col[0], 100u);
        EXPECT_EQ(col[1], 350u);
        EXPECT_EQ(col[2], 200u);
    }
}
