#include <Storages/MergeTree/Compaction/MergeSelectors/TTLMergeSelector.h>
#include <Storages/MergeTree/Compaction/PartitionStatistics.h>
#include <Storages/MergeTree/MergeTreeDataFormatVersion.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <limits>
#include <string>
#include <vector>

using namespace DB;

namespace
{

constexpr time_t now = 1'800'000'000;
constexpr Int64 delete_timeout = 1000;
constexpr Int64 recompress_timeout = 2000;

/// A part with expired row TTL and recompression TTL.
PartProperties makeExpiredPart(const std::string & name)
{
    return PartProperties{
        .name = name,
        .info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING),
        .size = 100,
        .rows = 10,
        .general_ttl_info = PartProperties::GeneralTTLInfo{
            .has_any_non_finished_ttls = true,
            .has_any_non_finished_row_ttls = true,
            .has_any_non_finished_column_ttls = false,
            .part_min_ttl = now - 10,
            .part_max_ttl = now - 10,
            .column_min_ttl = 0,
        },
        .recompression_ttl_info = PartProperties::RecompressTTLInfo{.will_change_codec = true, .next_recompress_ttl = now - 10},
    };
}

/// One range with one expired part in each of the partitions `1` and `2`.
PartsRanges makeRanges()
{
    return {{makeExpiredPart("1_1_1_0")}, {makeExpiredPart("2_2_2_0")}};
}

std::vector<std::string> selectedPartitions(const ITTLMergeSelector & selector)
{
    const PartsRanges ranges = makeRanges();
    const std::vector<MergeConstraint> constraints(2, MergeConstraint{std::numeric_limits<size_t>::max(), std::numeric_limits<size_t>::max()});

    std::vector<std::string> result;
    for (const auto & range : selector.select(ranges, constraints, nullptr))
        result.push_back(range.front().info.getPartitionId());

    std::sort(result.begin(), result.end());
    return result;
}

using Partitions = std::vector<std::string>;

/// A part of a table with `GROUP BY` TTLs: `group_by_min_of_max_ttl` is the time when all its rows expire for the first of the
/// unfinished `GROUP BY` rules, `part_min_ttl` and `part_max_ttl` are the bounds over all the TTLs of the table.
PartProperties makeGroupByPart(const std::string & name, time_t part_min_ttl, time_t group_by_min_of_max_ttl, time_t part_max_ttl,
    bool has_row_delete_ttl = false, time_t row_delete_min_ttl = 0)
{
    return PartProperties{
        .name = name,
        .info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING),
        .size = 100,
        .rows = 10,
        .general_ttl_info = PartProperties::GeneralTTLInfo{
            .has_any_non_finished_ttls = true,
            .has_any_non_finished_row_ttls = true,
            .has_any_non_finished_column_ttls = false,
            .part_min_ttl = part_min_ttl,
            .part_max_ttl = part_max_ttl,
            .column_min_ttl = 0,
            .has_any_non_finished_row_delete_ttls = has_row_delete_ttl,
            .row_delete_min_ttl = row_delete_min_ttl,
            .has_any_non_finished_group_by_ttls = true,
            .group_by_min_of_max_ttl = group_by_min_of_max_ttl,
        },
    };
}

std::vector<std::string> selectedParts(const ITTLMergeSelector & selector, const PartsRanges & ranges)
{
    const std::vector<MergeConstraint> constraints(ranges.size(), MergeConstraint{std::numeric_limits<size_t>::max(), std::numeric_limits<size_t>::max()});

    std::vector<std::string> result;
    for (const auto & range : selector.select(ranges, constraints, nullptr))
        for (const auto & part : range)
            result.push_back(part.name);

    std::sort(result.begin(), result.end());
    return result;
}

using Parts = std::vector<std::string>;

}

TEST(TTLMergeSelector, RowDeletePostponedByLastDeleteMerge)
{
    PartitionsStatistics stats;
    stats["1"].delete_ttl_applied_at = now - delete_timeout + 1;
    stats["2"].delete_ttl_applied_at = now - delete_timeout;

    EXPECT_EQ(selectedPartitions(TTLRowDeleteMergeSelector(stats, delete_timeout, now)), Partitions{"2"});
}

TEST(TTLMergeSelector, NoLastMergeIsNotPostponed)
{
    PartitionsStatistics stats;
    stats["1"];
    stats["2"].recompression_ttl_applied_at = now;

    EXPECT_EQ(selectedPartitions(TTLRowDeleteMergeSelector(stats, delete_timeout, now)), (Partitions{"1", "2"}));
}

TEST(TTLMergeSelector, RecompressPostponedOnlyByLastRecompressMerge)
{
    PartitionsStatistics stats;
    stats["1"].recompression_ttl_applied_at = now - recompress_timeout + 1;
    stats["2"].delete_ttl_applied_at = now;

    EXPECT_EQ(selectedPartitions(TTLRecompressMergeSelector(stats, recompress_timeout, now)), Partitions{"2"});
}

TEST(TTLMergeSelector, DropIsNeverPostponed)
{
    PartitionsStatistics stats;
    stats["1"].delete_ttl_applied_at = now;
    stats["2"].recompression_ttl_applied_at = now;

    EXPECT_EQ(selectedPartitions(TTLPartDropMergeSelector(stats, now, /*max_parts_to_drop_at_once_=*/0)), (Partitions{"1", "2"}));
}

TEST(TTLMergeSelector, TimeoutOverflowPostponesForever)
{
    /// The due time does not fit into `time_t`: the sum must not overflow.
    PartitionsStatistics stats;
    stats["1"].delete_ttl_applied_at = now;
    stats["2"];

    EXPECT_EQ(selectedPartitions(TTLRowDeleteMergeSelector(stats, std::numeric_limits<Int64>::max(), now)), Partitions{"2"});
}

TEST(TTLMergeSelector, GroupByTakesPartFullyExpiredForOneRule)
{
    PartitionsStatistics stats;
    stats["1"];
    stats["2"];
    stats["3"];

    const PartsRanges ranges = {
        /// All the rows have expired for one `GROUP BY` rule, another TTL of the table is not due yet.
        {makeGroupByPart("1_1_1_0", /*part_min_ttl=*/ now - 100, /*group_by_min_of_max_ttl=*/ now - 10, /*part_max_ttl=*/ now + 1000)},
        /// Only some rows have expired for the `GROUP BY` rule.
        {makeGroupByPart("2_2_2_0", /*part_min_ttl=*/ now - 100, /*group_by_min_of_max_ttl=*/ now + 10, /*part_max_ttl=*/ now + 1000)},
        /// All the rows have expired for every TTL.
        {makeGroupByPart("3_3_3_0", /*part_min_ttl=*/ now - 100, /*group_by_min_of_max_ttl=*/ now - 50, /*part_max_ttl=*/ now - 10)},
    };

    /// The selector of the `GROUP BY` TTLs doesn't wait for the other TTLs and doesn't take a part with unexpired rows.
    EXPECT_EQ(selectedParts(TTLGroupByMergeSelector(stats, delete_timeout, now), ranges), (Parts{"1_1_1_0", "3_3_3_0"}));

    /// The drop selector waits for every TTL of the table, and the selector of the row TTLs takes any part with expired rows.
    EXPECT_EQ(selectedParts(TTLPartDropMergeSelector(stats, now, /*max_parts_to_drop_at_once_=*/0), ranges), Parts{"3_3_3_0"});
    EXPECT_EQ(selectedParts(TTLRowDeleteMergeSelector(stats, delete_timeout, now), ranges), (Parts{"1_1_1_0", "2_2_2_0", "3_3_3_0"}));

    /// With the `GROUP BY` TTLs left to their own selector, the selector of the row TTLs takes no part for them.
    EXPECT_EQ(selectedParts(TTLRowDeleteMergeSelector(stats, delete_timeout, now, /*group_by_only_fully_expired_parts_=*/ true), ranges), Parts{});
}

TEST(TTLMergeSelector, RowDeleteWithoutGroupByTakesOnlyRowDeleteTTLs)
{
    PartitionsStatistics stats;
    stats["1"];
    stats["2"];

    const PartsRanges ranges = {
        /// Some rows have expired for the `GROUP BY` rule, none for the rule deleting rows.
        {makeGroupByPart("1_1_1_0", /*part_min_ttl=*/ now - 100, /*group_by_min_of_max_ttl=*/ now + 10, /*part_max_ttl=*/ now + 1000,
            /*has_row_delete_ttl=*/ true, /*row_delete_min_ttl=*/ now + 500)},
        /// Some rows have expired for the rule deleting rows.
        {makeGroupByPart("2_2_2_0", /*part_min_ttl=*/ now - 100, /*group_by_min_of_max_ttl=*/ now + 10, /*part_max_ttl=*/ now + 1000,
            /*has_row_delete_ttl=*/ true, /*row_delete_min_ttl=*/ now - 5)},
    };

    EXPECT_EQ(selectedParts(TTLRowDeleteMergeSelector(stats, delete_timeout, now), ranges), (Parts{"1_1_1_0", "2_2_2_0"}));
    EXPECT_EQ(selectedParts(TTLRowDeleteMergeSelector(stats, delete_timeout, now, /*group_by_only_fully_expired_parts_=*/ true), ranges), Parts{"2_2_2_0"});
    EXPECT_EQ(selectedParts(TTLGroupByMergeSelector(stats, delete_timeout, now), ranges), Parts{});
}

TEST(TTLMergeSelector, GroupByPostponedByLastDeleteMerge)
{
    /// The merges of the `GROUP BY` TTLs are `TTLDelete` merges: they share `merge_with_ttl_timeout` with the row TTLs.
    PartitionsStatistics stats;
    stats["1"].delete_ttl_applied_at = now - delete_timeout + 1;
    stats["2"].delete_ttl_applied_at = now - delete_timeout;
    stats["3"].recompression_ttl_applied_at = now;

    const PartsRanges ranges = {
        {makeGroupByPart("1_1_1_0", now - 100, now - 10, now + 1000)},
        {makeGroupByPart("2_2_2_0", now - 100, now - 10, now + 1000)},
        {makeGroupByPart("3_3_3_0", now - 100, now - 10, now + 1000)},
    };

    EXPECT_EQ(selectedParts(TTLGroupByMergeSelector(stats, delete_timeout, now), ranges), (Parts{"2_2_2_0", "3_3_3_0"}));
}

TEST(ApplyInMemoryTTLMergeTimes, UsesLatestOfStoredAndInMemoryTimes)
{
    PartitionsStatistics stats;
    stats["1"].delete_ttl_applied_at = 100;
    stats["1"].recompression_ttl_applied_at = 300;
    stats["2"].delete_ttl_applied_at = 100;

    applyInMemoryTTLMergeTimes(stats, {{"1", 200}, {"2", 50}}, {{"1", 250}}, /*use_stored_times=*/true);

    EXPECT_EQ(stats["1"].delete_ttl_applied_at, 200);
    EXPECT_EQ(stats["1"].recompression_ttl_applied_at, 300);
    EXPECT_EQ(stats["2"].delete_ttl_applied_at, 100);
    EXPECT_EQ(stats["2"].recompression_ttl_applied_at, 0);
}

TEST(ApplyInMemoryTTLMergeTimes, IgnoresStoredTimesWithoutSetting)
{
    PartitionsStatistics stats;
    stats["1"].delete_ttl_applied_at = 300;
    stats["1"].recompression_ttl_applied_at = 300;
    stats["2"].delete_ttl_applied_at = 300;

    applyInMemoryTTLMergeTimes(stats, {{"1", 200}}, {}, /*use_stored_times=*/false);

    EXPECT_EQ(stats["1"].delete_ttl_applied_at, 200);
    EXPECT_EQ(stats["1"].recompression_ttl_applied_at, 0);
    EXPECT_EQ(stats["2"].delete_ttl_applied_at, 0);
}

TEST(ApplyInMemoryTTLMergeTimes, DoesNotAddPartitions)
{
    /// The statistics must stay calculated from the parts of the selection only.
    PartitionsStatistics stats;
    stats["1"];

    applyInMemoryTTLMergeTimes(stats, {{"1", 200}, {"2", 200}}, {{"3", 200}}, /*use_stored_times=*/true);

    EXPECT_EQ(stats.size(), size_t{1});
    EXPECT_EQ(stats["1"].delete_ttl_applied_at, 200);
}
