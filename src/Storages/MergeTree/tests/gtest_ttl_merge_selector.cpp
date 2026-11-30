#include <Storages/MergeTree/Compaction/MergeSelectors/TTLMergeSelector.h>
#include <Storages/MergeTree/Compaction/PartitionStatistics.h>
#include <Storages/MergeTree/MergeTreeDataFormatVersion.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Core/Field.h>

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

MergeTreeSettings makeSettings(Int64 ttl_timeout = delete_timeout)
{
    MergeTreeSettings settings;
    settings.set("merge_with_ttl_timeout", Field(ttl_timeout));
    settings.set("merge_with_recompression_ttl_timeout", Field(recompress_timeout));
    return settings;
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

}

TEST(TTLMergeSelector, RowDeletePostponedByLastDeleteMerge)
{
    PartitionsStatistics stats;
    stats["1"].last_delete_ttl_merge_time = now - delete_timeout + 1;
    stats["2"].last_delete_ttl_merge_time = now - delete_timeout;

    EXPECT_EQ(selectedPartitions(TTLRowDeleteMergeSelector(stats, makeSettings(), now)), Partitions{"2"});
}

TEST(TTLMergeSelector, NoLastMergeIsNotPostponed)
{
    PartitionsStatistics stats;
    stats["1"];
    stats["2"].last_recompression_ttl_merge_time = now;

    EXPECT_EQ(selectedPartitions(TTLRowDeleteMergeSelector(stats, makeSettings(), now)), (Partitions{"1", "2"}));
}

TEST(TTLMergeSelector, RecompressPostponedOnlyByLastRecompressMerge)
{
    /// Partition `1` is postponed by the recompression timeout, which is longer than the delete timeout.
    PartitionsStatistics stats;
    stats["1"].last_recompression_ttl_merge_time = now - recompress_timeout + 1;
    stats["2"].last_delete_ttl_merge_time = now;

    EXPECT_EQ(selectedPartitions(TTLRecompressMergeSelector(stats, makeSettings(), now)), Partitions{"2"});
}

TEST(TTLMergeSelector, DropIsNeverPostponed)
{
    PartitionsStatistics stats;
    stats["1"].last_delete_ttl_merge_time = now;
    stats["2"].last_recompression_ttl_merge_time = now;

    EXPECT_EQ(selectedPartitions(TTLPartDropMergeSelector(stats, now, /*max_parts_to_drop_at_once_=*/0)), (Partitions{"1", "2"}));
}

TEST(TTLMergeSelector, TimeoutOverflowPostponesForever)
{
    /// The due time does not fit into `time_t`: the sum must not overflow.
    PartitionsStatistics stats;
    stats["1"].last_delete_ttl_merge_time = now;
    stats["2"];

    const auto settings = makeSettings(std::numeric_limits<Int64>::max());
    EXPECT_EQ(selectedPartitions(TTLRowDeleteMergeSelector(stats, settings, now)), Partitions{"2"});
}

TEST(ApplyInMemoryTTLMergeTimes, UsesLatestOfStoredAndInMemoryTimes)
{
    PartitionsStatistics stats;
    stats["1"].last_delete_ttl_merge_time = 100;
    stats["1"].last_recompression_ttl_merge_time = 300;
    stats["2"].last_delete_ttl_merge_time = 100;

    applyInMemoryTTLMergeTimes(stats, {{"1", 200}, {"2", 50}}, {{"1", 250}}, /*use_stored_times=*/true);

    EXPECT_EQ(stats["1"].last_delete_ttl_merge_time, 200);
    EXPECT_EQ(stats["1"].last_recompression_ttl_merge_time, 300);
    EXPECT_EQ(stats["2"].last_delete_ttl_merge_time, 100);
    EXPECT_EQ(stats["2"].last_recompression_ttl_merge_time, 0);
}

TEST(ApplyInMemoryTTLMergeTimes, IgnoresStoredTimesWithoutSetting)
{
    PartitionsStatistics stats;
    stats["1"].last_delete_ttl_merge_time = 300;
    stats["1"].last_recompression_ttl_merge_time = 300;
    stats["2"].last_delete_ttl_merge_time = 300;

    applyInMemoryTTLMergeTimes(stats, {{"1", 200}}, {}, /*use_stored_times=*/false);

    EXPECT_EQ(stats["1"].last_delete_ttl_merge_time, 200);
    EXPECT_EQ(stats["1"].last_recompression_ttl_merge_time, 0);
    EXPECT_EQ(stats["2"].last_delete_ttl_merge_time, 0);
}

TEST(ApplyInMemoryTTLMergeTimes, DoesNotAddPartitions)
{
    /// The statistics must stay calculated from the parts of the selection only.
    PartitionsStatistics stats;
    stats["1"];

    applyInMemoryTTLMergeTimes(stats, {{"1", 200}, {"2", 200}}, {{"3", 200}}, /*use_stored_times=*/true);

    EXPECT_EQ(stats.size(), size_t{1});
    EXPECT_EQ(stats["1"].last_delete_ttl_merge_time, 200);
}
