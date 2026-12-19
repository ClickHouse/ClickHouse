#include <Storages/MergeTree/Compaction/MergeSelectors/SimpleMergeSelector.h>
#include <Storages/MergeTree/Compaction/MergeSelectors/TTLMergeSelector.h>
#include <Core/Field.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Common/Logger.h>
#include <Common/tests/gtest_global_context.h>

#include <base/unit.h>

#include <gtest/gtest.h>
#include <fmt/format.h>

#include <algorithm>
#include <iostream>
#include <limits>
#include <numeric>
#include <ranges>
#include <string>
#include <unordered_map>
#include <vector>

using namespace DB;

namespace
{

std::string partName(size_t index)
{
    return "all_" + std::to_string(index) + "_" + std::to_string(index) + "_0";
}

PartsRange makePartsRange(const std::vector<size_t> & sizes, const std::vector<time_t> & ages)
{
    EXPECT_EQ(sizes.size(), ages.size());
    PartsRange parts_range;
    for (size_t i = 0; i < std::min(sizes.size(), ages.size()); ++i)
    {
        std::string part_name = partName(i);
        parts_range.push_back(PartProperties
        {
            .name = part_name,
            .info = MergeTreePartInfo::fromPartName(part_name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING),
            .size = sizes[i],
            .age = ages[i],
            .rows = 100,
        });
    }

    return parts_range;
}

PartsRange makePartsRange(const std::vector<size_t> & sizes, time_t age)
{
    return makePartsRange(sizes, std::vector<time_t>(sizes.size(), age));
}

/// The names makePartsRange assigns, so a test can assert *which* parts were selected: a range
/// length alone cannot tell a correctly trimmed range apart from a differently placed one.
std::vector<std::string> partNames(const PartsRange & range)
{
    std::vector<std::string> names;
    names.reserve(range.size());
    for (const auto & part : range)
        names.push_back(part.name);
    return names;
}

/// Two large parts followed by a small one: the right-tail heuristic trims the small part
/// unless it is disabled for this range.
PartsRanges selectRightTailRange(SimpleMergeSelector::Settings settings, const std::vector<time_t> & ages)
{
    settings.base = 2.0;
    settings.enable_heuristic_to_align_parts = false;
    /// Isolate the right-tail heuristic; this one also needs `partitions_stats`.
    settings.enable_heuristic_to_lower_max_parts_to_merge_at_once = false;

    SimpleMergeSelector selector(settings);
    auto parts_range = makePartsRange({10 * MiB, 10 * MiB, 1024}, ages);
    std::vector<MergeConstraint> constraints{{100 * MiB, 1000}};

    return selector.select({parts_range}, constraints, nullptr);
}

PartitionsStatistics makeStatistics(const PartsRange & parts_range, time_t partition_min_age)
{
    PartitionsStatistics statistics;
    statistics["all"] = PartitionStatistics{
        .min_age = partition_min_age,
        .part_count = parts_range.size(),
        .total_size = std::accumulate(parts_range.begin(), parts_range.end(), size_t(0), [](size_t sum, const auto & part) { return sum + part.size; }),
    };

    return statistics;
}

}

TEST(SimpleMergeSelector, TestRowsConstraint)
{
    PartsRange parts_range;
    for (const auto & part_name : {"all_0_0_0", "all_1_1_0", "all_2_2_0"})
    {
        parts_range.push_back(PartProperties
        {
            .name = part_name,
            .info = MergeTreePartInfo::fromPartName(part_name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING),
            .size = 10 * 1024,
            .age = 0,
            .rows = 100,
        });
    }

    PartitionsStatistics statistics;
    statistics["all"] = PartitionStatistics{
        .min_age = std::ranges::min(parts_range | std::views::transform(&PartProperties::age)),
        .part_count = parts_range.size(),
        .total_size = 10 * 1024 * 3,
    };

    SimpleMergeSelector::Settings settings;
    settings.base = 2.0;
    settings.partitions_stats = &statistics;

    SimpleMergeSelector selector(settings);
    size_t max_bytes = 100 * 1024 * 1024;

    {
        size_t max_rows = 1000;
        std::vector<MergeConstraint> constraints{{max_bytes, max_rows}};
        auto selected = selector.select({parts_range}, constraints, nullptr);

        ASSERT_EQ(selected.size(), 1);
        ASSERT_EQ(selected[0].size(), 3);
    }

    {
        size_t max_rows = 250;
        std::vector<MergeConstraint> constraints{{max_bytes, max_rows}};
        auto selected = selector.select({parts_range}, constraints, nullptr);

        ASSERT_EQ(selected.size(), 1);
        ASSERT_EQ(selected[0].size(), 2);
    }

    {
        size_t max_rows = 50;
        std::vector<MergeConstraint> constraints{{max_bytes, max_rows}};
        auto selected = selector.select({parts_range}, constraints, nullptr);

        ASSERT_EQ(selected.size(), 0);
    }
}


/// Simulation parameters for testing merge selector behavior under rapid small part insertion.
struct SimulationResult
{
    size_t total_bytes_written = 0;   /// Total bytes written by merges (write amplification numerator)
    size_t total_source_bytes = 0;    /// Total bytes from original inserts
    size_t num_merges = 0;            /// Number of merge operations performed
    size_t max_parts = 0;             /// Maximum number of parts observed at any point
    size_t final_parts = 0;           /// Number of parts at end of simulation

    [[nodiscard]] double writeAmplification() const
    {
        return static_cast<double>(total_bytes_written + total_source_bytes) / static_cast<double>(total_source_bytes);
    }
};

/// Simulate rapid small part insertion and merging.
///
/// Model: every `insert_interval_sec` seconds, a new part of `part_size` bytes is inserted.
/// After each insert, we run merge selection; if a merge is selected, we execute it
/// (replace the range with a single merged part, age = 0). Time advances by
/// max(insert_interval, merge_time), where merge_time = sum_size / merge_speed.
/// After all inserts, we keep running merge selection (with time advancing) until
/// no more merges are possible or 60 days pass.
static SimulationResult runSimulation(
    const SimpleMergeSelector::Settings & settings,
    size_t num_inserts,
    size_t part_size,
    size_t part_rows,
    time_t insert_interval_sec,
    size_t merge_speed_bytes_per_sec = 100 * 1024 * 1024)
{
    SimulationResult result;

    /// Master's `enable_heuristic_to_lower_max_parts_to_merge_at_once` (default on) is an
    /// orthogonal optimization that requires per-partition statistics and would perturb this
    /// controlled write-amplification measurement. Disable it so the simulation isolates the
    /// small-parts batching behavior under test, matching the selector used when the pinned
    /// values below were measured.
    SimpleMergeSelector::Settings sim_settings = settings;
    sim_settings.enable_heuristic_to_lower_max_parts_to_merge_at_once = false;

    PartsRange parts;
    int64_t next_block = 0;

    const size_t max_bytes = 100ULL * 1024 * 1024 * 1024;
    const size_t max_rows = std::numeric_limits<size_t>::max();
    std::vector<MergeConstraint> constraints{{max_bytes, max_rows}};

    auto age_all_parts = [&](time_t delta)
    {
        PartsRange aged;
        aged.reserve(parts.size());
        for (auto & p : parts)
        {
            aged.push_back(PartProperties{
                .name = p.name,
                .info = p.info,
                .size = p.size,
                .age = p.age + delta,
                .rows = p.rows,
            });
        }
        parts.swap(aged);
    };

    auto try_merge = [&]() -> bool
    {
        SimpleMergeSelector selector(sim_settings);
        PartsRanges selected = selector.select({parts}, constraints, nullptr);
        if (selected.empty())
            return false;

        const auto & sel = selected[0];
        /// Find the range in parts by matching names
        size_t merge_begin = 0;
        size_t merge_end = 0;
        for (size_t i = 0; i < parts.size(); ++i)
        {
            if (parts[i].name == sel.front().name)
                merge_begin = i;
            if (parts[i].name == sel.back().name)
            {
                merge_end = i + 1;
                break;
            }
        }

        size_t sum_size = 0;
        size_t sum_rows = 0;
        int64_t min_block = parts[merge_begin].info.min_block;
        int64_t max_block = parts[merge_begin].info.max_block;
        uint32_t max_level = parts[merge_begin].info.level;
        for (size_t i = merge_begin; i < merge_end; ++i)
        {
            sum_size += parts[i].size;
            sum_rows += parts[i].rows;
            min_block = std::min(min_block, parts[i].info.min_block);
            max_block = std::max(max_block, parts[i].info.max_block);
            max_level = std::max(max_level, parts[i].info.level);
        }

        result.total_bytes_written += sum_size;
        result.num_merges++;

        auto merged_name = fmt::format("all_{}_{}_{}", min_block, max_block, max_level + 1);
        auto merged_info = MergeTreePartInfo::fromPartName(merged_name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);

        /// Calculate merge time and advance ages
        time_t merge_time = std::max<time_t>(1, static_cast<time_t>(sum_size / merge_speed_bytes_per_sec));
        age_all_parts(merge_time);

        PartsRange new_parts;
        new_parts.reserve(parts.size() - (merge_end - merge_begin) + 1);
        for (size_t i = 0; i < merge_begin; ++i)
            new_parts.push_back(std::move(parts[i]));

        new_parts.push_back(PartProperties{
            .name = merged_name,
            .info = merged_info,
            .size = sum_size,
            .age = 0,
            .rows = sum_rows,
        });

        for (size_t i = merge_end; i < parts.size(); ++i)
            new_parts.push_back(std::move(parts[i]));

        parts.swap(new_parts);
        return true;
    };

    /// Phase 1: Insert parts and run merges
    for (size_t i = 0; i < num_inserts; ++i)
    {
        auto name = fmt::format("all_{0}_{0}_0", next_block);
        auto info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
        parts.push_back(PartProperties{
            .name = name,
            .info = info,
            .size = part_size,
            .age = 0,
            .rows = part_rows,
        });
        next_block++;
        result.total_source_bytes += part_size;

        /// Advance time by insert interval
        age_all_parts(insert_interval_sec);

        result.max_parts = std::max(result.max_parts, parts.size());

        /// Try to merge after each insert
        while (try_merge())
        {
            result.max_parts = std::max(result.max_parts, parts.size());
        }
    }

    /// Phase 2: Let time pass and keep merging until stable
    for (time_t extra = 0; extra < 60 * 86400; extra += 60)
    {
        age_all_parts(60);

        bool merged = false;
        while (try_merge())
        {
            merged = true;
            result.max_parts = std::max(result.max_parts, parts.size());
        }
        if (!merged && extra > 86400)
            break;
    }

    result.final_parts = parts.size();
    return result;
}


/// Test that small_parts_min_count reduces write amplification under rapid small part insertion.
///
/// Scenario: 200 small parts (1 MB each) inserted every 1 second.
/// Without small_parts_min_count: selector may merge 2-3 fresh parts at a time -> many small merges -> high write amplification.
/// With small_parts_min_count = 8: forces batching of fresh small parts -> fewer, larger merges.
TEST(SimpleMergeSelector, SmallPartsMinCountReducesWriteAmplification)
{
    const size_t num_inserts = 200;
    const size_t part_size = 1 * 1024 * 1024;       /// 1 MB
    const size_t part_rows = 10000;
    const time_t insert_interval = 1;                /// 1 second between inserts

    /// Baseline: no small parts restriction (small_parts_min_count = 0 means disabled)
    SimpleMergeSelector::Settings baseline_settings;
    baseline_settings.base = 5;
    auto baseline = runSimulation(baseline_settings, num_inserts, part_size, part_rows, insert_interval);

    /// With small parts restriction: require at least 8 parts when all parts are small (< 10 MB) and fresh (< 600 s)
    SimpleMergeSelector::Settings small_settings;
    small_settings.base = 5;
    small_settings.small_parts_threshold = 10 * 1024 * 1024;  /// 10 MB
    small_settings.small_parts_min_count = 8;
    small_settings.small_parts_max_age = 600;                  /// 10 minutes
    auto with_small = runSimulation(small_settings, num_inserts, part_size, part_rows, insert_interval);

    std::cerr << "=== Small Parts Min Count Simulation ===" << std::endl;
    std::cerr << "Baseline:        WA=" << baseline.writeAmplification()
              << " merges=" << baseline.num_merges
              << " max_parts=" << baseline.max_parts
              << " final_parts=" << baseline.final_parts << std::endl;
    std::cerr << "With small_parts: WA=" << with_small.writeAmplification()
              << " merges=" << with_small.num_merges
              << " max_parts=" << with_small.max_parts
              << " final_parts=" << with_small.final_parts << std::endl;

    /// The simulation is fully deterministic (integer part sizes, no randomness), so both
    /// results are bit-reproducible. Pin them to the measured values with a narrow tolerance
    /// instead of a wide upper bound: this protects the PR's "negligible write amplification
    /// change" contract. The previous `baseline + 0.5` bound stayed green even if this workload
    /// drifted to e.g. 3.8, whereas these assertions fail on any change larger than 0.01. The
    /// setting trades a tiny write-amplification increase (3.31 -> 3.325) for a large merge-count
    /// reduction (42 -> 26). If the selector or the simulation legitimately changes, update the
    /// expected values here rather than widening the tolerance.
    EXPECT_NEAR(baseline.writeAmplification(), 3.31, 0.01)
        << "Baseline write amplification changed; update the expected value if this is intended";
    EXPECT_NEAR(with_small.writeAmplification(), 3.325, 0.01)
        << "Small parts restriction changed write amplification beyond the expected ~3.325";
    EXPECT_LT(with_small.num_merges, baseline.num_merges)
        << "Small parts restriction should reduce merge count";
}


/// Regression test: right-tail trimming must not bypass small_parts_min_count.
///
/// The `enable_heuristic_to_remove_small_parts_at_right` heuristic in `Estimator::consider`
/// trims small parts from the right end of a candidate range. Without an explicit re-check,
/// a candidate that passes `allow` with size == small_parts_min_count can be shortened to a
/// merge of fewer parts, violating the user's batching contract.
///
/// Scenario: one larger fresh small part on the left followed by a tail of tiny fresh parts.
/// `allow` accepts the full range because size == small_parts_min_count, but trimming would
/// reduce it to 2-3 parts. With the fix in place, the candidate must be rejected.
TEST(SimpleMergeSelector, SmallPartsMinCountSurvivesRightTailTrim)
{
    SimpleMergeSelector::Settings settings;
    /// Disable the orthogonal max-parts heuristic (needs partition stats) to isolate the gate under test.
    settings.enable_heuristic_to_lower_max_parts_to_merge_at_once = false;
    /// base = 2 so that the full 8-part range passes the base-ratio check in `allow`
    /// (ratio is ~3.5 here; with base = 5 and fresh parts the range would be rejected
    /// before ever reaching the post-trim gate, making the test vacuous).
    settings.base = 2;
    settings.small_parts_threshold = 10 * 1024 * 1024;
    settings.small_parts_min_count = 8;
    settings.small_parts_max_age = 600;
    settings.enable_heuristic_to_remove_small_parts_at_right = true;

    PartsRange parts;
    auto add_part = [&](int64_t block, size_t size, time_t age)
    {
        auto name = fmt::format("all_{0}_{0}_0", block);
        auto info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
        parts.push_back(PartProperties{
            .name = name,
            .info = info,
            .size = size,
            .age = age,
            .rows = 1000,
        });
    };

    /// 8 fresh small parts: [9 MiB, 7 x 64 KiB]. All under `small_parts_threshold` (10 MiB).
    /// The 64 KiB tail is < 1% of the 9.4 MiB sum, so it would be trimmed.
    add_part(0, 9 * 1024 * 1024, 1);
    for (int64_t i = 1; i < 8; ++i)
        add_part(i, 64 * 1024, 1);

    SimpleMergeSelector selector(settings);
    std::vector<MergeConstraint> constraints{{100ULL * 1024 * 1024 * 1024, std::numeric_limits<size_t>::max()}};
    PartsRanges selected = selector.select({parts}, constraints, nullptr);

    /// The full range satisfies `allow` (size == min_count), but trimming would shorten it
    /// below min_count. The fix rejects such candidates, and no other allowed range exists.
    ASSERT_TRUE(selected.empty())
        << "small_parts_min_count must be enforced after right-tail trimming";
}


/// Regression test: `small_parts_min_count` must use the trimmed range's `max_age`, not
/// the pre-trim `max_age`. If the right tail contains the only old part and trimming
/// removes it, the surviving range is all-small-fresh and below `min_count` — exactly the
/// case the setting must block. Using the pre-trim `max_age` would see "old" and let the
/// merge through.
///
/// Scenario: seven fresh equal-sized small parts followed by one tiny old part at the
/// right tail (< 1% of total size, so trimming will remove it). Pre-trim `max_age` is
/// old, post-trim `max_age` is fresh.
TEST(SimpleMergeSelector, SmallPartsMinCountUsesTrimmedMaxAge)
{
    SimpleMergeSelector::Settings settings;
    /// Disable the orthogonal max-parts heuristic (needs partition stats) to isolate the gate under test.
    settings.enable_heuristic_to_lower_max_parts_to_merge_at_once = false;
    settings.base = 5;
    settings.small_parts_threshold = 10 * 1024 * 1024;
    settings.small_parts_min_count = 8;
    settings.small_parts_max_age = 600;
    settings.enable_heuristic_to_remove_small_parts_at_right = true;

    PartsRange parts;
    auto add_part = [&](int64_t block, size_t size, time_t age)
    {
        auto name = fmt::format("all_{0}_{0}_0", block);
        auto info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
        parts.push_back(PartProperties{
            .name = name,
            .info = info,
            .size = size,
            .age = age,
            .rows = 1000,
        });
    };

    /// 8 small parts: 7 x 1 MiB fresh + 1 x 8 KiB OLD at right tail.
    /// Pre-trim max_age = 700 (bypasses the small-parts gate in `allow`).
    /// Pre-trim sum_size = 7 MiB + 8 KiB; tail is < 1% of sum, so right-tail trimming
    /// removes it, leaving a 7-part range that is all small and all fresh — exactly
    /// what `small_parts_min_count = 8` is supposed to block.
    for (int64_t i = 0; i < 7; ++i)
        add_part(i, 1024 * 1024, 1);
    add_part(7, 8 * 1024, 700);

    SimpleMergeSelector selector(settings);
    std::vector<MergeConstraint> constraints{{100ULL * 1024 * 1024 * 1024, std::numeric_limits<size_t>::max()}};
    PartsRanges selected = selector.select({parts}, constraints, nullptr);

    /// With the fix, `max_age` is recomputed over the trimmed range (all fresh),
    /// the gate fires, and the candidate is rejected. No other allowed range exists.
    ASSERT_TRUE(selected.empty())
        << "small_parts_min_count must use trimmed max_age, not pre-trim max_age";
}


/// Regression test: right-tail trimming must not bypass `min_parts_to_merge_at_once` either.
///
/// `allow` checks `min_parts_to_merge_at_once` before `Estimator::consider` runs the
/// right-tail trimming, so a candidate that passes with exactly the minimum number of
/// parts could be shortened below it — e.g. with `min_parts_to_merge_at_once = 8` and
/// sizes [9 MiB, 7 x 64 KiB], the 8-part range passes `allow`, then trimming keeps only
/// two parts. The same post-trim re-check that guards `small_parts_min_count` must
/// guard `min_parts_to_merge_at_once`.
TEST(SimpleMergeSelector, MinPartsToMergeAtOnceSurvivesRightTailTrim)
{
    SimpleMergeSelector::Settings settings;
    /// Disable the orthogonal max-parts heuristic (needs partition stats) to isolate the gate under test.
    settings.enable_heuristic_to_lower_max_parts_to_merge_at_once = false;
    /// base = 2 so that the full 8-part range passes the base-ratio check in `allow`
    /// (ratio is ~3.5 here; with the default base of 5 and fresh parts nothing would be
    /// selected regardless of the post-trim re-check, making the test vacuous).
    settings.base = 2;
    settings.min_parts_to_merge_at_once = 8;
    settings.enable_heuristic_to_remove_small_parts_at_right = true;

    PartsRange parts;
    auto add_part = [&](int64_t block, size_t size, time_t age)
    {
        auto name = fmt::format("all_{0}_{0}_0", block);
        auto info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
        parts.push_back(PartProperties{
            .name = name,
            .info = info,
            .size = size,
            .age = age,
            .rows = 1000,
        });
    };

    /// 8 parts: [9 MiB, 7 x 64 KiB]. The 64 KiB tail is < 1% of the sum, so it would
    /// be trimmed, shrinking the only `allow`-approved range to 2 parts.
    add_part(0, 9 * 1024 * 1024, 1);
    for (int64_t i = 1; i < 8; ++i)
        add_part(i, 64 * 1024, 1);

    SimpleMergeSelector selector(settings);
    std::vector<MergeConstraint> constraints{{100ULL * 1024 * 1024 * 1024, std::numeric_limits<size_t>::max()}};
    PartsRanges selected = selector.select({parts}, constraints, nullptr);

    ASSERT_TRUE(selected.empty())
        << "min_parts_to_merge_at_once must be enforced after right-tail trimming";
}


/// Companion test: the post-trim `min_parts_to_merge_at_once` re-check must keep the
/// precedence that `allow` gives to `min_age_to_force_merge`. A range whose parts have
/// all aged past the force-merge threshold merges regardless of the minimum part count,
/// even when trimming shrinks it below that minimum.
TEST(SimpleMergeSelector, MinAgeToForceMergeOverridesMinPartsAfterTrim)
{
    SimpleMergeSelector::Settings settings;
    /// Disable the orthogonal max-parts heuristic (needs partition stats) to isolate the gate under test.
    settings.enable_heuristic_to_lower_max_parts_to_merge_at_once = false;
    settings.base = 5;
    settings.min_parts_to_merge_at_once = 8;
    settings.min_age_to_force_merge = 3600;
    settings.enable_heuristic_to_remove_small_parts_at_right = true;

    PartsRange parts;
    auto add_part = [&](int64_t block, size_t size, time_t age)
    {
        auto name = fmt::format("all_{0}_{0}_0", block);
        auto info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
        parts.push_back(PartProperties{
            .name = name,
            .info = info,
            .size = size,
            .age = age,
            .rows = 1000,
        });
    };

    /// Same geometry as above, but all parts are older than `min_age_to_force_merge`.
    add_part(0, 9 * 1024 * 1024, 4000);
    for (int64_t i = 1; i < 8; ++i)
        add_part(i, 64 * 1024, 4000);

    SimpleMergeSelector selector(settings);
    std::vector<MergeConstraint> constraints{{100ULL * 1024 * 1024 * 1024, std::numeric_limits<size_t>::max()}};
    PartsRanges selected = selector.select({parts}, constraints, nullptr);

    ASSERT_FALSE(selected.empty())
        << "min_age_to_force_merge must still override min_parts_to_merge_at_once after trimming";
}


/// Companion test for the small-parts gate: the post-trim `small_parts_min_count` re-check
/// must keep the precedence that `allow` gives to `min_age_to_force_merge`. A range whose
/// parts have all aged past the force-merge threshold merges regardless of the minimum part
/// count, even when trimming shrinks it below that minimum.
///
/// The parts here are aged into the window `[min_age_to_force_merge, small_parts_max_age)`:
/// they are old enough to force-merge (age >= 100) but still younger than the small-parts
/// gate's own release valve (`small_parts_max_age = 600`). So only force-merge precedence —
/// not the gate's `max_age` escape hatch — can let them through. Without the exemption the
/// gate would defer these force-aged parts until `small_parts_max_age`, breaking the
/// force-merge contract and diverging from both `allow` and the `min_parts_to_merge_at_once`
/// re-check.
TEST(SimpleMergeSelector, MinAgeToForceMergeOverridesSmallPartsMinCountAfterTrim)
{
    SimpleMergeSelector::Settings settings;
    /// Disable the orthogonal max-parts heuristic (needs partition stats) to isolate the gate under test.
    settings.enable_heuristic_to_lower_max_parts_to_merge_at_once = false;
    settings.base = 5;
    settings.small_parts_threshold = 10 * 1024 * 1024;
    settings.small_parts_min_count = 8;
    settings.small_parts_max_age = 600;
    settings.min_age_to_force_merge = 100;
    settings.enable_heuristic_to_remove_small_parts_at_right = true;

    PartsRange parts;
    auto add_part = [&](int64_t block, size_t size, time_t age)
    {
        auto name = fmt::format("all_{0}_{0}_0", block);
        auto info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
        parts.push_back(PartProperties{
            .name = name,
            .info = info,
            .size = size,
            .age = age,
            .rows = 1000,
        });
    };

    /// Same [9 MiB, 7 x 64 KiB] geometry that the small-parts trim tests use (the 64 KiB
    /// tail is < 1% of the sum, so it is trimmed down to two parts), but all parts have
    /// age 200: past `min_age_to_force_merge` (100), below `small_parts_max_age` (600).
    add_part(0, 9 * 1024 * 1024, 200);
    for (int64_t i = 1; i < 8; ++i)
        add_part(i, 64 * 1024, 200);

    SimpleMergeSelector selector(settings);
    std::vector<MergeConstraint> constraints{{100ULL * 1024 * 1024 * 1024, std::numeric_limits<size_t>::max()}};
    PartsRanges selected = selector.select({parts}, constraints, nullptr);

    ASSERT_FALSE(selected.empty())
        << "min_age_to_force_merge must still override small_parts_min_count after trimming";
}

/// Same as above, but the force merge comes from `min_partition_age_to_force_merge` alone
/// (`min_age_to_force_merge` is disabled). An idle partition passes `allow` through partition
/// age, so the post-trim `small_parts_min_count` re-check must not filter the range back out
/// until `small_parts_max_age` expires.
TEST(SimpleMergeSelector, MinPartitionAgeToForceMergeOverridesSmallPartsMinCountAfterTrim)
{
    /// Same [9 MiB, 7 x 64 KiB] geometry, all parts have age 200: below `small_parts_max_age` (600).
    std::vector<size_t> sizes{9 * MiB};
    sizes.resize(8, 64 * 1024);
    auto parts_range = makePartsRange(sizes, /*age=*/200);
    /// The partition has not received inserts for 200 seconds: past `min_partition_age_to_force_merge` (100).
    auto statistics = makeStatistics(parts_range, /*partition_min_age=*/200);

    SimpleMergeSelector::Settings settings;
    settings.enable_heuristic_to_lower_max_parts_to_merge_at_once = false;
    settings.base = 5;
    settings.small_parts_threshold = 10 * MiB;
    settings.small_parts_min_count = 8;
    settings.small_parts_max_age = 600;
    settings.min_age_to_force_merge = 0;
    settings.min_partition_age_to_force_merge = 100;
    settings.partitions_stats = &statistics;
    settings.enable_heuristic_to_remove_small_parts_at_right = true;

    SimpleMergeSelector selector(settings);
    std::vector<MergeConstraint> constraints{{100ULL * 1024 * 1024 * 1024, std::numeric_limits<size_t>::max()}};
    PartsRanges selected = selector.select({parts_range}, constraints, nullptr);

    ASSERT_FALSE(selected.empty())
        << "min_partition_age_to_force_merge must still override small_parts_min_count after trimming";
}


/// Regression test for the *untrimmed* small-parts gate in `allow` (the `max_age` check).
///
/// The gate must key off `max_age` — the age of the oldest part in the candidate range — not
/// `min_age` (the youngest). As soon as any part in a below-`min_count` small range is older
/// than `small_parts_max_age`, the restriction is lifted so a backlog of stale small parts is
/// not deferred forever. If the check regressed to `min_age`, a range with one old part and
/// several fresh ones would still look "fresh" and be blocked.
///
/// Unlike `SmallPartsMinCountUsesTrimmedMaxAge`, this exercises the pre-trim path directly:
/// all parts are equal-sized (so right-tail trimming is a no-op) and the range stays below
/// `small_parts_min_count`, so `allow`'s `size < small_parts_min_count` gate is armed and the
/// only thing that lets the merge through is the `max_age` escape valve.
TEST(SimpleMergeSelector, SmallPartsMinCountUntrimmedMaxAgeLiftsGate)
{
    SimpleMergeSelector::Settings settings;
    /// Disable the orthogonal max-parts heuristic (needs partition stats) to isolate the gate under test.
    settings.enable_heuristic_to_lower_max_parts_to_merge_at_once = false;
    settings.base = 5;
    settings.small_parts_threshold = 10 * 1024 * 1024;
    settings.small_parts_min_count = 8;
    settings.small_parts_max_age = 600;
    settings.enable_heuristic_to_remove_small_parts_at_right = true;

    PartsRange parts;
    auto add_part = [&](int64_t block, size_t size, time_t age)
    {
        auto name = fmt::format("all_{0}_{0}_0", block);
        auto info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
        parts.push_back(PartProperties{
            .name = name,
            .info = info,
            .size = size,
            .age = age,
            .rows = 1000,
        });
    };

    /// Seven equal 1 MiB small parts (all below `small_parts_threshold`), only 7 < 8 =
    /// `small_parts_min_count`, so the gate is armed. Six are fresh (age 1) and the first
    /// one is aged 700 > `small_parts_max_age` (600). Equal sizes mean no right-tail
    /// trimming, so the range reaches `allow` untrimmed with `max_age = 700` and `min_age = 1`.
    add_part(0, 1024 * 1024, 700);
    for (int64_t i = 1; i < 7; ++i)
        add_part(i, 1024 * 1024, 1);

    SimpleMergeSelector selector(settings);
    std::vector<MergeConstraint> constraints{{100ULL * 1024 * 1024 * 1024, std::numeric_limits<size_t>::max()}};
    PartsRanges selected = selector.select({parts}, constraints, nullptr);

    /// The oldest part exceeds `small_parts_max_age`, so the gate is lifted and a merge is
    /// returned even though the range is below `small_parts_min_count`. Had the gate used
    /// `min_age` instead of `max_age`, the range would look fresh and be blocked (no other
    /// range qualifies), leaving `selected` empty.
    ASSERT_FALSE(selected.empty())
        << "small_parts gate must use max_age: an old part must lift the restriction on the untrimmed range";
}


/// Regression test: the default-on `enable_heuristic_to_lower_max_parts_to_merge_at_once`
/// must not make `small_parts_min_count` unattainable.
///
/// Candidate enumeration in `selectWithinPartsRange` stops at the effective
/// `max_parts_to_merge_at_once`. As a partition approaches `parts_to_throw_insert`, the
/// fullness heuristic lowers that cap (with the defaults it drops below 8 at ~2981 parts).
/// If the cap falls below `small_parts_min_count`, no all-small all-fresh candidate can ever
/// reach the required width, so the gate would silently turn into "block all fresh small
/// merges until `small_parts_max_age`" instead of "batch at least N parts". The selector
/// therefore extends enumeration only to the first all-small, all-fresh batch of the minimum
/// width; stale and large ranges retain the heuristic-lowered cap.
TEST(SimpleMergeSelector, SmallPartsMinCountSurvivesLoweredMaxPartsCap)
{
    SimpleMergeSelector::Settings settings;
    /// base = 2 so the 8-part equal-size range passes the base-ratio check in `allow`.
    settings.base = 2;
    settings.small_parts_threshold = 10 * 1024 * 1024;
    settings.small_parts_min_count = 8;
    settings.small_parts_max_age = 600;
    /// The heuristic under test stays at its default (enabled). Report a nearly full
    /// partition (2990 of 3000 parts): the fullness formula lowers the effective max-parts
    /// cap to `base + (max_parts_to_merge_at_once - base) * (1 - ((2990 - base) / (3000 -
    /// base)) ^ 5)` = `2 + 98 * (1 - 0.98347)` = 3, below `small_parts_min_count` = 8.
    settings.enable_heuristic_to_lower_max_parts_to_merge_at_once = true;

    PartsRange parts;
    auto add_part = [&](int64_t block, size_t size, time_t age)
    {
        auto name = fmt::format("all_{0}_{0}_0", block);
        auto info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING);
        parts.push_back(PartProperties{
            .name = name,
            .info = info,
            .size = size,
            .age = age,
            .rows = 1000,
        });
    };

    /// Eight equal fresh 1 MiB parts: all small (below `small_parts_threshold`), all fresh
    /// (below `small_parts_max_age`), exactly `small_parts_min_count` of them, equal sizes
    /// so right-tail trimming is a no-op.
    for (int64_t i = 0; i < 8; ++i)
        add_part(i, 1024 * 1024, 1);

    PartitionsStatistics statistics;
    statistics["all"] = PartitionStatistics{
        .min_age = 1,
        .part_count = 2990,
        .total_size = 2990ULL * 1024 * 1024,
    };
    settings.partitions_stats = &statistics;

    SimpleMergeSelector selector(settings);
    std::vector<MergeConstraint> constraints{{100ULL * 1024 * 1024 * 1024, std::numeric_limits<size_t>::max()}};
    PartsRanges selected = selector.select({parts}, constraints, nullptr);

    /// Despite the lowered cap, the first all-small, all-fresh 8-part batch is an eligible
    /// candidate and must be selected. Without the fix, enumeration stops at 6
    /// parts, every candidate fails the `size < small_parts_min_count` gate, and nothing
    /// is selected until the age valve fires.
    ASSERT_EQ(selected.size(), 1)
        << "the lowered max-parts cap must not make small_parts_min_count unattainable";
    ASSERT_EQ(selected[0].size(), 8);
}


TEST(SimpleMergeSelector, SmallPartsMinCountDoesNotLiftCapForStaleParts)
{
    SimpleMergeSelector::Settings settings;
    settings.base = 2;
    settings.small_parts_threshold = 10 * 1024 * 1024;
    settings.small_parts_min_count = 8;
    settings.small_parts_max_age = 600;

    PartsRange parts;
    for (int64_t i = 0; i < 8; ++i)
    {
        auto name = fmt::format("all_{0}_{0}_0", i);
        parts.push_back(PartProperties{
            .name = name,
            .info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING),
            .size = 1024 * 1024,
            .age = 700,
            .rows = 1000,
        });
    }

    PartitionsStatistics statistics;
    statistics["all"] = PartitionStatistics{
        .min_age = 700,
        .part_count = 2990,
        .total_size = 2990ULL * 1024 * 1024,
    };
    settings.partitions_stats = &statistics;

    SimpleMergeSelector selector(settings);
    std::vector<MergeConstraint> constraints{{100ULL * 1024 * 1024 * 1024, std::numeric_limits<size_t>::max()}};
    PartsRanges selected = selector.select({parts}, constraints, nullptr);

    /// The freshness valve makes these candidates ineligible for the cap extension. The
    /// fullness heuristic's cap is 3 (same partition statistics and arithmetic as in
    /// `SmallPartsMinCountSurvivesLoweredMaxPartsCap`), so the selector must not invent an
    /// 8-part stale merge.
    ASSERT_EQ(selected.size(), 1);
    ASSERT_EQ(selected[0].size(), 3);
}


TEST(SimpleMergeSelector, SmallPartsMinCountDoesNotLiftCapForForceMergeEligibleParts)
{
    SimpleMergeSelector::Settings settings;
    settings.base = 2;
    settings.small_parts_threshold = 10 * 1024 * 1024;
    settings.small_parts_min_count = 8;
    settings.small_parts_max_age = 600;
    /// These parts are fresh enough for the gate but old enough to be force merged.
    settings.min_age_to_force_merge = 100;

    PartsRange parts;
    for (int64_t i = 0; i < 8; ++i)
    {
        auto name = fmt::format("all_{0}_{0}_0", i);
        parts.push_back(PartProperties{
            .name = name,
            .info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING),
            .size = 1024 * 1024,
            .age = 200,
            .rows = 1000,
        });
    }

    /// A nearly full partition, so the fullness heuristic lowers the effective cap to 3.
    PartitionsStatistics statistics;
    statistics["all"] = PartitionStatistics{
        .min_age = 200,
        .part_count = 2990,
        .total_size = 2990ULL * 1024 * 1024,
    };
    settings.partitions_stats = &statistics;

    SimpleMergeSelector selector(settings);
    std::vector<MergeConstraint> constraints{{100ULL * 1024 * 1024 * 1024, std::numeric_limits<size_t>::max()}};
    PartsRanges selected = selector.select({parts}, constraints, nullptr);

    /// `allow` accepts these ranges through `min_age_to_force_merge` before the small-parts
    /// gate is ever evaluated, so the gate is not what blocks the capped candidate and the
    /// cap extension must not fire. Otherwise enabling `small_parts_min_count` would widen
    /// the emitted force merge from 3 to 8 parts on saturated partitions.
    ASSERT_EQ(selected.size(), 1);
    ASSERT_EQ(selected[0].size(), 3);
}

namespace
{

/// Eight equal parts of `size` bytes and `age` seconds in a partition reported as nearly full
/// (2990 of 3000 parts), so the default-on fullness heuristic lowers the effective max-parts
/// cap to 3 (see SmallPartsMinCountSurvivesLoweredMaxPartsCap for the arithmetic).
PartsRanges selectEightPartsOnNearlyFullPartition(SimpleMergeSelector::Settings settings, size_t size, time_t age, time_t partition_min_age)
{
    PartsRange parts;
    for (int64_t i = 0; i < 8; ++i)
    {
        auto name = fmt::format("all_{0}_{0}_0", i);
        parts.push_back(PartProperties{
            .name = name,
            .info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING),
            .size = size,
            .age = age,
            .rows = 1000,
        });
    }

    PartitionsStatistics statistics;
    statistics["all"] = PartitionStatistics{
        .min_age = partition_min_age,
        .part_count = 2990,
        .total_size = 2990ULL * size,
    };
    settings.partitions_stats = &statistics;

    SimpleMergeSelector selector(settings);
    std::vector<MergeConstraint> constraints{{100ULL * 1024 * 1024 * 1024, std::numeric_limits<size_t>::max()}};
    return selector.select({parts}, constraints, nullptr);
}

}

TEST(SimpleMergeSelector, MinPartsToMergeAtOnceSurvivesLoweredMaxPartsCap)
{
    SimpleMergeSelector::Settings settings;
    /// base = 2 so the 8-part equal-size range passes the base-ratio check in `allow`.
    settings.base = 2;
    /// The small-parts gate is disabled: this is about the pre-existing floor alone.
    settings.small_parts_min_count = 0;
    settings.min_parts_to_merge_at_once = 8;

    /// Eight fresh 1 MiB parts, nothing else. The lowered cap of 3 is below the floor of 8,
    /// so without compensation `allow` only ever sees widths 2..3, rejects them all, and the
    /// partition cannot merge until a force-merge setting fires.
    PartsRanges selected = selectEightPartsOnNearlyFullPartition(settings, 1024 * 1024, /*age=*/1, /*partition_min_age=*/1);

    ASSERT_EQ(selected.size(), 1)
        << "the lowered max-parts cap must not make min_parts_to_merge_at_once unattainable";
    ASSERT_EQ(selected[0].size(), 8);
}


TEST(SimpleMergeSelector, MinPartsToMergeAtOnceCapCompensationStopsAtTheFloor)
{
    SimpleMergeSelector::Settings settings;
    settings.base = 2;
    settings.min_parts_to_merge_at_once = 5;

    /// Compensation enumerates only up to the floor: the emitted range is exactly 5 parts wide,
    /// not the 8 parts that the uncapped selector would pick.
    PartsRanges selected = selectEightPartsOnNearlyFullPartition(settings, 1024 * 1024, /*age=*/1, /*partition_min_age=*/1);

    ASSERT_EQ(selected.size(), 1);
    ASSERT_EQ(selected[0].size(), 5);
}


TEST(SimpleMergeSelector, MinPartsToMergeAtOnceDoesNotLiftCapForForceMergeEligibleParts)
{
    SimpleMergeSelector::Settings settings;
    settings.base = 2;
    settings.min_parts_to_merge_at_once = 8;
    /// Old enough to be force merged.
    settings.min_age_to_force_merge = 100;

    PartsRanges selected = selectEightPartsOnNearlyFullPartition(settings, 1024 * 1024, /*age=*/200, /*partition_min_age=*/200);

    /// `allow` accepts these ranges through `min_age_to_force_merge` before the floor is ever
    /// evaluated, so the floor is not what blocks the capped candidate and the cap extension
    /// must not fire: the force merge stays 3 parts wide on a saturated partition.
    ASSERT_EQ(selected.size(), 1);
    ASSERT_EQ(selected[0].size(), 3);
}


TEST(SimpleMergeSelector, MinPartsToMergeAtOnceDoesNotLiftCapForPartitionAgeForceMerge)
{
    SimpleMergeSelector::Settings settings;
    settings.base = 2;
    settings.min_parts_to_merge_at_once = 8;
    /// The partition stopped receiving inserts long ago, so every range in it is force merged.
    settings.min_partition_age_to_force_merge = 3600;

    PartsRanges selected = selectEightPartsOnNearlyFullPartition(settings, 1024 * 1024, /*age=*/7200, /*partition_min_age=*/7200);

    /// Same precedence as for `min_age_to_force_merge`: forcing by partition age waives the
    /// floor in `allow`, so the lowered cap is kept and the force merge is 3 parts wide.
    ASSERT_EQ(selected.size(), 1);
    ASSERT_EQ(selected[0].size(), 3);
}

namespace
{

PartProperties makeIndexClearPart(
    const String & name,
    time_t next_index_clear_ttl,
    bool can_clear_indexes,
    size_t size = 100,
    bool is_in_volume_where_merges_avoid = false)
{
    return PartProperties{
        .name = name,
        .info = MergeTreePartInfo::fromPartName(name, MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING),
        .all_ttl_calculated_if_any = true,
        .is_in_volume_where_merges_avoid = is_in_volume_where_merges_avoid,
        .size = size,
        .rows = 100,
        .next_index_clear_ttl = next_index_clear_ttl,
        .can_clear_indexes = can_clear_indexes,
    };
}

const std::vector<MergeConstraint> unlimited_constraints{{std::numeric_limits<size_t>::max(), std::numeric_limits<size_t>::max()}};

String selectOneIndexClearPart(const PartsRange & parts)
{
    const time_t current_time = 100;
    const auto statistics = makeStatistics(parts, /*partition_min_age=*/0);
    TTLIndexClearMergeSelector selector(statistics, current_time);
    const auto selected = selector.select(PartsRanges{parts}, unlimited_constraints, nullptr);
    if (selected.empty())
        return "";
    EXPECT_EQ(selected.size(), 1);
    EXPECT_EQ(selected.front().size(), 1);
    return selected.front().front().name;
}

}

TEST(TTLIndexClearMergeSelector, SkipsIneligibleParts)
{
    /// The earlier-expiring part is not eligible, so the later one is selected.
    EXPECT_EQ(selectOneIndexClearPart(
        {
            makeIndexClearPart("all_1_1_0", /*next_index_clear_ttl=*/10, /*can_clear_indexes=*/false),
            makeIndexClearPart("all_2_2_0", /*next_index_clear_ttl=*/20, /*can_clear_indexes=*/true),
        }), "all_2_2_0");
}

TEST(TTLIndexClearMergeSelector, SelectsOneEarliestExpiredPart)
{
    /// Adjacent expired parts are not combined, and a part that has not expired yet is skipped.
    EXPECT_EQ(selectOneIndexClearPart(
        {
            makeIndexClearPart("all_1_1_0", /*next_index_clear_ttl=*/50, /*can_clear_indexes=*/true),
            makeIndexClearPart("all_2_2_0", /*next_index_clear_ttl=*/30, /*can_clear_indexes=*/true),
            makeIndexClearPart("all_3_3_0", /*next_index_clear_ttl=*/101, /*can_clear_indexes=*/true),
        }), "all_2_2_0");
}

TEST(TTLIndexClearMergeSelector, IgnoresSizeAndVolume)
{
    /// The merge hardlinks the part's files, so a huge part on a volume that avoids merges is selected.
    EXPECT_EQ(selectOneIndexClearPart(
        {makeIndexClearPart("all_1_1_0", /*next_index_clear_ttl=*/10, /*can_clear_indexes=*/true, /*size=*/1ULL << 50, /*is_in_volume_where_merges_avoid=*/true)}),
        "all_1_1_0");
}

TEST(SimpleMergeSelector, ForceMergeByPartitionAge)
{
    /// A large part with a small one after it is not merged by the base heuristic.
    auto parts_range = makePartsRange({10 * MiB, 1024}, /*age=*/7200);
    auto statistics = makeStatistics(parts_range, /*partition_min_age=*/7200);

    std::vector<MergeConstraint> constraints{{100 * MiB, 1000}};

    {
        SimpleMergeSelector::Settings settings;
        settings.partitions_stats = &statistics;

        auto selected = SimpleMergeSelector(settings).select({parts_range}, constraints, nullptr);
        ASSERT_EQ(selected.size(), 0);
    }

    {
        SimpleMergeSelector::Settings settings;
        settings.partitions_stats = &statistics;
        settings.min_partition_age_to_force_merge = 3600;

        auto selected = SimpleMergeSelector(settings).select({parts_range}, constraints, nullptr);
        ASSERT_EQ(selected.size(), 1);
        ASSERT_EQ(partNames(selected[0]), (std::vector<std::string>{partName(0), partName(1)}));
    }
}

TEST(SimpleMergeSelector, NoForceMergeWhilePartitionReceivesInserts)
{
    auto parts_range = makePartsRange({10 * MiB, 1024}, /*age=*/7200);
    /// The youngest part of the partition (in another range) is too young.
    auto statistics = makeStatistics(parts_range, /*partition_min_age=*/5);

    SimpleMergeSelector::Settings settings;
    settings.partitions_stats = &statistics;
    settings.min_partition_age_to_force_merge = 3600;

    std::vector<MergeConstraint> constraints{{100 * MiB, 1000}};
    auto selected = SimpleMergeSelector(settings).select({parts_range}, constraints, nullptr);

    ASSERT_EQ(selected.size(), 0);
}

TEST(SimpleMergeSelector, ForceMergeByPartitionAgeCompactsTheSmallTail)
{
    /// What the setting is for: an idle partition gets its trailing small part merged away, which the
    /// base heuristic refuses as an unbalanced merge.
    auto parts_range = makePartsRange({10 * MiB, 10 * MiB, 1024}, /*age=*/7200);
    auto statistics = makeStatistics(parts_range, /*partition_min_age=*/7200);

    std::vector<MergeConstraint> constraints{{100 * MiB, 1000}};

    {
        SimpleMergeSelector::Settings settings;
        settings.partitions_stats = &statistics;

        auto selected = SimpleMergeSelector(settings).select({parts_range}, constraints, nullptr);
        ASSERT_EQ(selected.size(), 0);
    }

    {
        SimpleMergeSelector::Settings settings;
        settings.partitions_stats = &statistics;
        settings.min_partition_age_to_force_merge = 3600;

        /// The tail ends up in the merge, and not because this setting disables the right-tail
        /// heuristic - it does not. That heuristic only trims a range of three parts or more, so
        /// the cheapest candidate here is the two-part range ending at the tail.
        auto selected = SimpleMergeSelector(settings).select({parts_range}, constraints, nullptr);
        ASSERT_EQ(selected.size(), 1);
        ASSERT_EQ(partNames(selected[0]), (std::vector<std::string>{partName(1), partName(2)}));
    }
}

TEST(SimpleMergeSelector, ForceMergeByPartitionAgeWaivesMinPartsToMergeAtOnce)
{
    /// Forcing is an early return placed next to `min_age_to_force_merge`, so it waives the
    /// `min_parts_to_merge_at_once` floor exactly like that setting does: the same two-part range is
    /// picked as when no floor is configured (see ForceMergeByPartitionAgeCompactsTheSmallTail).
    auto parts_range = makePartsRange({10 * MiB, 10 * MiB, 1024}, /*age=*/7200);
    auto statistics = makeStatistics(parts_range, /*partition_min_age=*/7200);

    SimpleMergeSelector::Settings settings;
    settings.partitions_stats = &statistics;
    settings.min_partition_age_to_force_merge = 3600;
    settings.min_parts_to_merge_at_once = 3;

    std::vector<MergeConstraint> constraints{{100 * MiB, 1000}};
    auto selected = SimpleMergeSelector(settings).select({parts_range}, constraints, nullptr);

    ASSERT_EQ(selected.size(), 1);
    ASSERT_EQ(partNames(selected[0]), (std::vector<std::string>{partName(1), partName(2)}));
}

TEST(SimpleMergeSelector, PartNewerThanCurrentTimeIsNotOld)
{
    /// A part committed after the selection read the clock has a negative age: it is as young as a part
    /// can be, so neither the age-lowered base nor `min_age_to_force_merge` may apply to it.
    std::vector<MergeConstraint> constraints{{100 * MiB, 1000}};

    const auto count_selected = [&](const std::vector<size_t> & sizes, time_t age, size_t min_age_to_force_merge)
    {
        auto parts_range = makePartsRange(sizes, age);
        auto statistics = makeStatistics(parts_range, /*partition_min_age=*/age);

        SimpleMergeSelector::Settings settings;
        settings.partitions_stats = &statistics;
        settings.min_age_to_force_merge = min_age_to_force_merge;

        return SimpleMergeSelector(settings).select({parts_range}, constraints, nullptr).size();
    };

    /// Two equal parts pass the size ratio only once their age has lowered the base to 2.
    ASSERT_EQ(count_selected({1024, 1024}, /*age=*/7200, /*min_age_to_force_merge=*/0), 1);
    ASSERT_EQ(count_selected({1024, 1024}, /*age=*/0, /*min_age_to_force_merge=*/0), 0);
    ASSERT_EQ(count_selected({1024, 1024}, /*age=*/-1, /*min_age_to_force_merge=*/0), 0);

    /// An unbalanced pair is merged only when forced by age.
    ASSERT_EQ(count_selected({10 * MiB, 1024}, /*age=*/120, /*min_age_to_force_merge=*/60), 1);
    ASSERT_EQ(count_selected({10 * MiB, 1024}, /*age=*/-1, /*min_age_to_force_merge=*/60), 0);
}

TEST(SimpleMergeSelector, PartNewerThanCurrentTimeMakesItsRangeYoung)
{
    /// A range is as young as its youngest part, so old parts are merged without a part newer than the clock.
    std::vector<MergeConstraint> constraints{{100 * MiB, 1000}};

    const auto selected_parts = [&](const std::vector<time_t> & ages)
    {
        auto parts_range = makePartsRange(std::vector<size_t>(ages.size(), 1024), ages);
        auto statistics = makeStatistics(parts_range, /*partition_min_age=*/std::ranges::min(ages));

        SimpleMergeSelector::Settings settings;
        settings.partitions_stats = &statistics;

        auto selected = SimpleMergeSelector(settings).select({parts_range}, constraints, nullptr);
        return selected.empty() ? std::vector<std::string>{} : partNames(selected.front());
    };

    ASSERT_EQ(selected_parts({7200, 7200, 7200}), (std::vector<std::string>{partName(0), partName(1), partName(2)}));
    ASSERT_EQ(selected_parts({7200, 7200, -1}), (std::vector<std::string>{partName(0), partName(1)}));
    ASSERT_EQ(selected_parts({-1, 7200, 7200}), (std::vector<std::string>{partName(1), partName(2)}));
}

TEST(SimpleMergeSelector, PartNewerThanCurrentTimeIsFreshForSmallPartsAndRightTail)
{
    /// The small-parts gate, the post-trim rechecks and the right-tail threshold must treat a negative age as fresh.
    std::vector<MergeConstraint> constraints{{100 * MiB, 1000}};

    const auto lowered_cap_selection_size = [&](const std::vector<time_t> & ages)
    {
        auto parts_range = makePartsRange(std::vector<size_t>(8, MiB), ages);
        PartitionsStatistics statistics;
        statistics["all"] = PartitionStatistics{.min_age = 1, .part_count = 2990, .total_size = 2990 * MiB};

        SimpleMergeSelector::Settings settings;
        settings.base = 2;
        settings.small_parts_min_count = 8;
        settings.min_age_to_force_merge = 3600;
        settings.partitions_stats = &statistics;

        auto selected = SimpleMergeSelector(settings).select({parts_range}, constraints, nullptr);
        return selected.empty() ? 0 : selected.front().size();
    };

    /// A nearly full partition lowers the max-parts cap to 3, below `small_parts_min_count`; a batch of
    /// fresh small parts is still formed.
    ASSERT_EQ(lowered_cap_selection_size({-1, 1, 1, 1, 1, 1, 1, 1}), 8);
    ASSERT_EQ(lowered_cap_selection_size({1, 1, 1, 1, 1, 1, 1, -1}), 8);

    /// Right-tail trimming leaves 2 of 8 parts, and young parts do not waive `min_parts_to_merge_at_once`.
    std::vector<size_t> sizes(8, 64 * KiB);
    sizes[0] = 9 * MiB;
    auto parts_range = makePartsRange(sizes, -1);
    SimpleMergeSelector::Settings min_parts_settings;
    min_parts_settings.base = 2;
    min_parts_settings.min_parts_to_merge_at_once = 8;
    min_parts_settings.min_age_to_force_merge = 3600;
    min_parts_settings.enable_heuristic_to_lower_max_parts_to_merge_at_once = false;
    ASSERT_TRUE(SimpleMergeSelector(min_parts_settings).select({parts_range}, constraints, nullptr).empty());

    SimpleMergeSelector::Settings right_tail_settings;
    right_tail_settings.merge_selector_min_age_to_disable_right_tail_heuristic = 60;
    auto selected = selectRightTailRange(right_tail_settings, {-1, -1, -1});
    ASSERT_EQ(selected.size(), 1);
    EXPECT_EQ(partNames(selected[0]), (std::vector<std::string>{partName(0), partName(1)}));
}

TEST(MergeTreeDataMergerMutator, PartitionNewerThanCurrentTimeIsNotForceMerged)
{
    /// With `min_age_to_force_merge_on_partition_only`, a partition whose youngest part is newer than the
    /// clock reading (negative age) must not be force-merged in full.
    const auto & context = getContext().context;
    /// `getBestPartitionToOptimizeEntire` reads the merge pool size before it looks at the partition age.
    context->initializeBackgroundExecutorsIfNeeded();

    auto settings = std::make_shared<MergeTreeSettings>();
    settings->set("min_age_to_force_merge_seconds", Field(UInt64(60)));
    settings->set("min_age_to_force_merge_on_partition_only", Field(true));
    /// Do not depend on how busy the shared merge pool is.
    settings->set("number_of_free_entries_in_pool_to_execute_optimize_entire_partition", Field(UInt64(0)));

    const auto best_partition = [&](time_t min_age)
    {
        std::unordered_map<String, PartitionStatistics> stats;
        stats["p"] = PartitionStatistics{.min_age = min_age, .part_count = 2, .total_size = 2048};
        return getBestPartitionToOptimizeEntire(
            /*max_total_size_to_merge=*/0, /*max_parts_to_merge=*/std::numeric_limits<size_t>::max(), context, settings, stats, getLogger("PartitionNewerThanCurrentTimeIsNotForceMerged"));
    };

    ASSERT_EQ(best_partition(/*min_age=*/120), "p");
    ASSERT_EQ(best_partition(/*min_age=*/-1), "");
}

TEST(SimpleMergeSelector, RemovesSmallPartsAtRightByDefault)
{
    auto selected = selectRightTailRange(SimpleMergeSelector::Settings{}, {100, 100, 100});

    ASSERT_EQ(selected.size(), 1);
    EXPECT_EQ(partNames(selected[0]), (std::vector<std::string>{partName(0), partName(1)}));
}

TEST(SimpleMergeSelector, DoesNotRemoveSmallPartsAtRightWhenAllPartsAreOldEnough)
{
    SimpleMergeSelector::Settings settings;
    settings.merge_selector_min_age_to_disable_right_tail_heuristic = 60;

    auto selected = selectRightTailRange(settings, {100, 100, 100});

    ASSERT_EQ(selected.size(), 1);
    EXPECT_EQ(partNames(selected[0]), (std::vector<std::string>{partName(0), partName(1), partName(2)}));
}

TEST(SimpleMergeSelector, RemovesSmallPartsAtRightWhenAllPartsAreTooYoung)
{
    SimpleMergeSelector::Settings settings;
    settings.merge_selector_min_age_to_disable_right_tail_heuristic = 60;

    auto selected = selectRightTailRange(settings, {10, 10, 10});

    ASSERT_EQ(selected.size(), 1);
    EXPECT_EQ(partNames(selected[0]), (std::vector<std::string>{partName(0), partName(1)}));
}

TEST(SimpleMergeSelector, RemovesSmallPartsAtRightWhenSomePartsAreTooYoung)
{
    SimpleMergeSelector::Settings settings;
    settings.merge_selector_min_age_to_disable_right_tail_heuristic = 60;

    auto selected = selectRightTailRange(settings, {100, 10, 100});

    ASSERT_EQ(selected.size(), 1);
    EXPECT_EQ(partNames(selected[0]), (std::vector<std::string>{partName(0), partName(1)}));
}

TEST(SimpleMergeSelector, DoesNotRemoveSmallPartsAtRightAtAgeThreshold)
{
    SimpleMergeSelector::Settings settings;
    settings.merge_selector_min_age_to_disable_right_tail_heuristic = 60;

    auto selected = selectRightTailRange(settings, {60, 60, 60});

    ASSERT_EQ(selected.size(), 1);
    EXPECT_EQ(partNames(selected[0]), (std::vector<std::string>{partName(0), partName(1), partName(2)}));
}

TEST(SimpleMergeSelector, DoesNotRemoveSmallPartsAtRightWhenHeuristicDisabled)
{
    SimpleMergeSelector::Settings settings;
    settings.enable_heuristic_to_remove_small_parts_at_right = false;
    settings.merge_selector_min_age_to_disable_right_tail_heuristic = 60;

    auto selected = selectRightTailRange(settings, {10, 10, 10});

    ASSERT_EQ(selected.size(), 1);
    EXPECT_EQ(partNames(selected[0]), (std::vector<std::string>{partName(0), partName(1), partName(2)}));
}
