#pragma once

#include <Common/DequeWithMemoryTracking.h>
#include <Common/JSONBuilder.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Storages/MergeTree/MarkRange.h>
#include <base/types.h>

#include <atomic>
#include <cstddef>
#include <deque>
#include <memory>
#include <optional>
#include <string>
#include <vector>


namespace DB
{

/// What index and projection analysis decided, as data.
///
/// Introspection only: nothing reads these to execute a query, they exist to be shown.

enum class PlanIndexType : uint8_t
{
    None,
    MinMax,
    Partition,
    PrimaryKey,
    Skip,
    PrimaryKeyExpand,
    Statistics,
    NonIntersectingSplit,
};

/// What a stage of type `Skip` did: apply one skip index, combine the results of the skip indexes for a condition with
/// `OR` (`use_skip_indexes_for_disjunctions`), or select the granules of `ORDER BY ... LIMIT` by a `minmax` index.
enum class PlanSkipIndexStage : uint8_t
{
    Index,
    Combined,
    TopK,
};

/// What one replica contributed, when the analysis was distributed.
struct PlanDistributedIndexStat
{
    std::string address = {};
    size_t num_parts_send = 0;
    size_t num_parts_received = 0;
    size_t num_granules_send = 0;
    size_t num_granules_received = 0;
};

struct PlanIndexStat
{
    PlanIndexType type;
    std::string name = {};
    std::string part_name = {};
    std::string description = {};
    std::string condition = {};
    std::vector<std::string> used_keys = {}; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- filled from `KeyCondition::Description::used_keys` and `StatisticsPartPruner::getUsedColumns`
    size_t num_parts_after;
    size_t num_granules_after;
    MarkRanges::SearchAlgorithm search_algorithm = {MarkRanges::SearchAlgorithm::Unknown};

    VectorWithMemoryTracking<PlanDistributedIndexStat> distributed = {};

    /// For the `index_analysis` column of `system.query_log`, which shows every stage on its own.

    PlanSkipIndexStage skip_stage = PlanSkipIndexStage::Index;
    /// The type of a skip index, as in its declaration: `minmax`, `set`, `bloom_filter`, `text`, ...
    std::string index_kind = {};
    /// The skip index is applied when the data is read (`use_skip_indexes_on_data_read`), so the analysis kept the granules.
    bool applied_on_data_read = false;
    /// What the stage received, where the stage counts it: the stages of a part may run in an order of their own (see
    /// `computeSkipIndexOrder`), so the result of the previous stage in the list is not always the input of the next one.
    std::optional<size_t> num_parts_before = {};
    std::optional<size_t> num_granules_before = {};
    /// Time the stage took, summed over the threads of the analysis, where the stage is timed.
    std::optional<UInt64> elapsed_us = {};
    size_t num_threads = 0;
};

using PlanIndexStats = VectorWithMemoryTracking<PlanIndexStat>;

/// Counters of one skip index, or of the JOIN runtime filter, that a read applies while it reads the data, part by part
/// (see `MergeTreeSkipIndexReader`). Updated once per part, read when the query finishes, for the `index_analysis` column of `system.query_log`.
struct PlanReadTimeIndexStat
{
    std::string name = {};
    std::string index_kind = {};
    std::string condition = {};

    std::atomic<UInt64> parts_before = 0;
    std::atomic<UInt64> parts_after = 0;
    std::atomic<UInt64> granules_before = 0;
    std::atomic<UInt64> granules_after = 0;
    std::atomic<UInt64> elapsed_us = 0;

    void add(size_t granules_before_, size_t granules_after_, UInt64 elapsed_us_)
    {
        parts_before.fetch_add(1, std::memory_order_relaxed);
        if (granules_after_)
            parts_after.fetch_add(1, std::memory_order_relaxed);
        granules_before.fetch_add(granules_before_, std::memory_order_relaxed);
        granules_after.fetch_add(granules_after_, std::memory_order_relaxed);
        elapsed_us.fetch_add(elapsed_us_, std::memory_order_relaxed);
    }
};

/// The counters of the indexes a read applies while it reads the data. Shared by the reader and the query, which reads
/// them when the query finishes.
struct PlanReadTimeIndexStats
{
    /// By position in the skip indexes of the reader.
    explicit PlanReadTimeIndexStats(size_t num_skip_indexes) : skip_indexes(num_skip_indexes) {}

    VectorWithMemoryTracking<PlanReadTimeIndexStat> skip_indexes;
    /// The combination of the results of the skip indexes for a condition with `OR`, when it is used.
    bool has_combined = false;
    PlanReadTimeIndexStat combined;
    /// The JOIN runtime filter, by the primary key, the global row index and the skip indexes on its keys together.
    bool has_runtime_filter = false;
    PlanReadTimeIndexStat runtime_filter;
};

using PlanReadTimeIndexStatsPtr = std::shared_ptr<PlanReadTimeIndexStats>;

struct PlanProjectionStat
{
    std::string name = {};
    std::string description = {};
    std::string condition = {};
    MarkRanges::SearchAlgorithm search_algorithm = {MarkRanges::SearchAlgorithm::Unknown};
    UInt64 selected_parts = 0;
    UInt64 selected_ranges = 0;
    UInt64 selected_marks = 0;
    UInt64 selected_rows = 0;
    UInt64 filtered_parts = 0;
};

/// `deque` is used to ensure stable addresses during projection analysis stats building.
using PlanProjectionStats = DequeWithMemoryTracking<PlanProjectionStat>;

const char * toString(PlanIndexType type);
std::string_view toString(MarkRanges::SearchAlgorithm search_algorithm);

/// The `Indexes` and `Projections` entries of a plan document. Null when there is nothing to say,
/// so a caller can skip the key entirely.
/// `with_addresses` is false for the plan stored in `system.query_log.query_plan`, which keeps
/// what each replica contributed but not which replica it was.
JSONBuilder::ItemPtr indexStatsToJSON(const PlanIndexStats & index_stats, bool with_addresses = true);
JSONBuilder::ItemPtr projectionStatsToJSON(const PlanProjectionStats & projection_stats);

}
