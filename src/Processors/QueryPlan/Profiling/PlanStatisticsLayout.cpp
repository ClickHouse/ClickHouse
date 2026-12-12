#include <Processors/QueryPlan/Profiling/PlanStatisticsLayout.h>

#include <Common/Exception.h>

#include <algorithm>
#include <array>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

namespace
{

namespace Kind = PlanStatisticsKind;

constexpr std::array group_placements = {
    GroupPlacement{MetricGroupKey::Cost, Kind::join, "Cost", {}},
    GroupPlacement{MetricGroupKey::Selectivity, Kind::join, "Selectivity", {}},
    GroupPlacement{MetricGroupKey::Output, Kind::join, "Output", {}},
    /// The sides of a join, as they are when its inputs are not swapped: `Left` is probed and `Right`
    /// built. A swapped join has them the other way round (see `joinSidePlacement`).
    GroupPlacement{MetricGroupKey::Left, Kind::join, "Probe", {}},
    GroupPlacement{MetricGroupKey::Right, Kind::join, "Build", {}},
    GroupPlacement{MetricGroupKey::HashTable, Kind::join, "HashTable", {}},
    GroupPlacement{MetricGroupKey::Buffer, Kind::join, "Buffer", {}},
    /// The total bytes the step spilled; a join also has the bytes of each side as fields of that side.
    GroupPlacement{MetricGroupKey::Spill, Kind::common, "Spilled", {}},
    /// At the step only when the stage they belong to did not run; otherwise they are moved into it.
    GroupPlacement{MetricGroupKey::Build, Kind::join, "Build", {}},
    GroupPlacement{MetricGroupKey::RuntimeFilter, Kind::runtime_filter, "", {}},
    GroupPlacement{MetricGroupKey::Probe, Kind::join, "Probe", {}},
    GroupPlacement{MetricGroupKey::FilterProbe, Kind::runtime_filter, "Probe", {}},
    GroupPlacement{MetricGroupKey::Memory, Kind::aggregate, "MemoryBytes", MetricKey::Bytes},
    GroupPlacement{MetricGroupKey::InputLeft, Kind::join, "Probe.InputColumns", MetricKey::Unnamed},
    GroupPlacement{MetricGroupKey::InputRight, Kind::join, "Build.InputColumns", MetricKey::Unnamed},

    GroupPlacement{MetricGroupKey::IO, Kind::common, "IO", {}},
    GroupPlacement{MetricGroupKey::Time, Kind::common, "Time", {}},
    GroupPlacement{MetricGroupKey::Concurrency, Kind::common, "Concurrency", {}},
};

constexpr std::array stage_placements = {
    StagePlacement{"", Kind::common, "Main"},

    StagePlacement{"build", Kind::join, "Build"},
    StagePlacement{"probe", Kind::join, "Probe"},

    StagePlacement{"partial aggregation", Kind::aggregate, "PartialAggregation"},
    StagePlacement{"final aggregation", Kind::aggregate, "FinalAggregation"},

    StagePlacement{"scatter by partition", Kind::sort, "ScatterByPartition"},
    StagePlacement{"sorting", Kind::sort, "Sorting"},
    StagePlacement{"merge sorted streams", Kind::sort, "MergeSortedStreams"},
    StagePlacement{"finish sort", Kind::sort, "FinishSort"},

    StagePlacement{"read & aggregate", Kind::lazy_final, "ReadAndAggregate"},
    StagePlacement{"replacing merge", Kind::lazy_final, "ReplacingMerge"},
};

/// Every metric that is a field of a group, for `metricOfField`.
constexpr std::array metrics_with_fields = {
    MetricKey::InputRows, MetricKey::OutputRows, MetricKey::InputBytes, MetricKey::OutputBytes,
    MetricKey::Rows, MetricKey::RowsEstimated, MetricKey::Matched, MetricKey::MatchRate, MetricKey::Fanout,
    MetricKey::Estimated, MetricKey::Actual, MetricKey::EstimatedNDV, MetricKey::ActualCartesian, MetricKey::QError,
    MetricKey::UniqueKeys, MetricKey::Memory, MetricKey::Bytes, MetricKey::Buckets, MetricKey::Rehashes,
    MetricKey::LeftSpilled, MetricKey::RightSpilled, MetricKey::Spilled, MetricKey::Compressed,
    MetricKey::Size, MetricKey::Blocks, MetricKey::Storage,
    MetricKey::SortTime, MetricKey::SortTimeShare,
    MetricKey::Min, MetricKey::Median, MetricKey::Max, MetricKey::Sum,
    MetricKey::FilterType, MetricKey::ReplacedFilterType, MetricKey::Reason, MetricKey::SetBits,
    MetricKey::RowsChecked, MetricKey::RowsPassed, MetricKey::PassRate, MetricKey::RowsSkipped, MetricKey::RowsBeforeReady,
};

}

std::span<const GroupPlacement> groupPlacements()
{
    return group_placements;
}

const GroupPlacement & placementOf(MetricGroupKey group)
{
    const auto it = std::ranges::find(group_placements, group, &GroupPlacement::group);
    if (it == group_placements.end())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The metric group `{}` has no place in the query plan column", toString(group));
    return *it;
}

const GroupPlacement & joinSidePlacement(MetricGroupKey group, bool swapped)
{
    if (!swapped)
        return placementOf(group);

    switch (group)
    {
        case MetricGroupKey::Left: return placementOf(MetricGroupKey::Right);
        case MetricGroupKey::Right: return placementOf(MetricGroupKey::Left);
        case MetricGroupKey::InputLeft: return placementOf(MetricGroupKey::InputRight);
        case MetricGroupKey::InputRight: return placementOf(MetricGroupKey::InputLeft);
        default: return placementOf(group);
    }
}

std::span<const StagePlacement> stagePlacements()
{
    return stage_placements;
}

const StagePlacement & placementOfStage(std::string_view name)
{
    const auto it = std::ranges::find(stage_placements, name, &StagePlacement::name);
    if (it == stage_placements.end())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The stage `{}` has no place in the query plan column", name);
    return *it;
}

std::string_view fieldName(MetricKey key)
{
    switch (key)
    {
        /// A metric the step reports without a name of its own, being the only one in its group,
        /// which is then a single value (`GroupPlacement::single_value`).
        case MetricKey::Unnamed: return "Value";

        case MetricKey::InputRows: return "InputRows";
        case MetricKey::OutputRows: return "OutputRows";
        case MetricKey::InputBytes: return "InputBytes";
        case MetricKey::OutputBytes: return "OutputBytes";

        case MetricKey::Time: return "Time";
        case MetricKey::TimeShare: return "TimeShare";

        case MetricKey::Concurrency: return "Concurrency";

        case MetricKey::Rows: return "Rows";
        case MetricKey::RowsEstimated: return "RowsEstimated";
        case MetricKey::Matched: return "Matched";
        case MetricKey::MatchRate: return "MatchRate";
        case MetricKey::Fanout: return "Fanout";

        /// Estimated against actual, as the join-order optimizer's cost model saw it.
        case MetricKey::Estimated: return "Estimated";
        case MetricKey::Actual: return "Actual";
        case MetricKey::EstimatedNDV: return "EstimatedNDV";
        case MetricKey::ActualCartesian: return "ActualCartesian";
        case MetricKey::QError: return "QError";

        case MetricKey::UniqueKeys: return "UniqueKeys";
        case MetricKey::Memory: return "Memory";
        case MetricKey::Bytes: return "Bytes";
        case MetricKey::Buckets: return "Buckets";
        case MetricKey::Rehashes: return "Rehashes";

        case MetricKey::LeftSpilled: return "LeftSpilled";
        case MetricKey::RightSpilled: return "RightSpilled";
        case MetricKey::Spilled: return "Spilled";
        case MetricKey::Compressed: return "Compressed";

        case MetricKey::Size: return "Size";
        case MetricKey::Blocks: return "Blocks";
        case MetricKey::Storage: return "Storage";

        case MetricKey::SortTime: return "SortTimeNs";
        case MetricKey::SortTimeShare: return "SortShare";

        case MetricKey::Min: return "Min";
        case MetricKey::Median: return "Median";
        case MetricKey::Max: return "Max";
        case MetricKey::Sum: return "Sum";

        case MetricKey::FilterType: return "Type";
        case MetricKey::ReplacedFilterType: return "Replaced";
        case MetricKey::Reason: return "Reason";
        case MetricKey::SetBits: return "SetBits";
        case MetricKey::RowsChecked: return "RowsChecked";
        case MetricKey::RowsPassed: return "RowsPassed";
        case MetricKey::PassRate: return "PassRate";
        case MetricKey::RowsSkipped: return "RowsSkipped";
        case MetricKey::RowsBeforeReady: return "RowsBeforeReady";
    }
}

std::optional<MetricKey> metricOfField(std::string_view field)
{
    const auto it = std::ranges::find(metrics_with_fields, field, fieldName);
    if (it == metrics_with_fields.end())
        return std::nullopt;
    return *it;
}

}
