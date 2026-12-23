#include <Storages/MergeTree/Compaction/MergeSelectors/TrivialMergeSelector.h>
#include <Storages/MergeTree/Compaction/MergeSelectors/AllMergeSelector.h>
#include <Storages/MergeTree/MergeTreeDataFormatVersion.h>

#include <gtest/gtest.h>

#include <limits>
#include <vector>

using namespace DB;

namespace
{

constexpr size_t PART_SIZE = 100;
constexpr size_t PART_ROWS = 100;

PartsRange makePartsRange(size_t count)
{
    PartsRange range;
    for (size_t i = 0; i < count; ++i)
    {
        std::string name = "all_" + std::to_string(i) + "_" + std::to_string(i) + "_0";
        range.push_back(PartProperties{
            .name = name,
            .info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING),
            .size = PART_SIZE,
            .age = 0,
            .rows = PART_ROWS,
        });
    }
    return range;
}

const IMergeSelector::RangeFilter no_filter{};
/// Loose enough to admit the whole test range; tight enough to reject it.
const MergeConstraint loose{std::numeric_limits<size_t>::max(), std::numeric_limits<size_t>::max()};
const MergeConstraint tight{1, 1};

}

/// `Trivial` and `All` select a single merge. The `IMergeSelector` contract lets a selector return fewer
/// ranges than the requested constraints, so a multi-constraint request (as the `SharedMergeTree` merge
/// coordinator issues when it batches several merge requests into one call) must be served, not aborted.
/// Before the fix these selectors asserted `merge_constraints.size() == 1` and terminated assertion-enabled
/// builds. The second constraint is deliberately too tight to admit the range: a correct selector honors the
/// first constraint and returns exactly one range, so the test also catches a selector that silently skips
/// the request or uses the wrong constraint.

TEST(TrivialMergeSelector, ServesMultipleConstraintsHonoringTheFirst)
{
    PartsRanges ranges = {makePartsRange(10)}; /// >= num_parts_to_merge (default 10)
    std::vector<MergeConstraint> constraints = {loose, tight};

    PartsRanges selected = TrivialMergeSelector().select(ranges, constraints, no_filter);

    EXPECT_EQ(selected.size(), 1u);
}

TEST(AllMergeSelector, ServesMultipleConstraintsHonoringTheFirst)
{
    PartsRanges ranges = {makePartsRange(3)}; /// >= 2 parts
    std::vector<MergeConstraint> constraints = {loose, tight};

    PartsRanges selected = AllMergeSelector().select(ranges, constraints, no_filter);

    EXPECT_EQ(selected.size(), 1u);
}

/// Single-constraint behavior (the only shape the non-`SharedMergeTree` callers ever pass) is unchanged:
/// both selectors still return the one merge they would have selected.

TEST(TrivialMergeSelector, SingleConstraintStillSelects)
{
    PartsRanges ranges = {makePartsRange(10)};
    std::vector<MergeConstraint> constraints = {loose};

    PartsRanges selected = TrivialMergeSelector().select(ranges, constraints, no_filter);

    EXPECT_EQ(selected.size(), 1u);
}

TEST(AllMergeSelector, SingleConstraintStillSelects)
{
    PartsRanges ranges = {makePartsRange(3)};
    std::vector<MergeConstraint> constraints = {loose};

    PartsRanges selected = AllMergeSelector().select(ranges, constraints, no_filter);

    EXPECT_EQ(selected.size(), 1u);
}
