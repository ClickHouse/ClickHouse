#include <Processors/QueryPlan/Profiling/PlanStatisticsLayout.h>

#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/Profiling/Capture/PlanIndexStats.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <base/EnumReflection.h>

#include <fmt/format.h>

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

namespace Target = PlanStatisticsTarget;

constexpr std::array group_placements = {
    GroupPlacement{MetricGroupKey::Cost, Target::join, "Cost", {}},
    GroupPlacement{MetricGroupKey::Selectivity, Target::join, "Selectivity", {}},
    GroupPlacement{MetricGroupKey::Output, Target::join, "Output", {}},
    /// The sides of a join, as they are when its inputs are not swapped: `Left` is probed and `Right`
    /// built. A swapped join has them the other way round (see `joinSidePlacement`).
    GroupPlacement{MetricGroupKey::Left, Target::join, "Probe", {}},
    GroupPlacement{MetricGroupKey::Right, Target::join, "Build", {}},
    GroupPlacement{MetricGroupKey::HashTable, Target::join, "HashTable", {}},
    GroupPlacement{MetricGroupKey::Buffer, Target::join, "Buffer", {}},
    /// The total bytes the step spilled; a join also has the bytes of each side as fields of that side.
    GroupPlacement{MetricGroupKey::Spill, Target::common, "Spilled", {}},
    /// What a join reported about a stage that did not run; otherwise it is reported with the stage.
    GroupPlacement{MetricGroupKey::Build, Target::join, "Build", {}},
    GroupPlacement{MetricGroupKey::RuntimeFilter, Target::runtime_filter, "", {}},
    GroupPlacement{MetricGroupKey::Probe, Target::join, "Probe", {}},
    GroupPlacement{MetricGroupKey::FilterProbe, Target::runtime_filter, "Probe", {}},
    GroupPlacement{MetricGroupKey::Memory, Target::aggregation, "MemoryBytes", MetricKey::Bytes},
    GroupPlacement{MetricGroupKey::InputLeft, Target::join, "Probe.InputColumns", MetricKey::Unnamed},
    GroupPlacement{MetricGroupKey::InputRight, Target::join, "Build.InputColumns", MetricKey::Unnamed},

    GroupPlacement{MetricGroupKey::IO, Target::common, "IO", {}},
    GroupPlacement{MetricGroupKey::Time, Target::common, "Time", {}},
    GroupPlacement{MetricGroupKey::Concurrency, Target::common, "Concurrency", {}},
};

/// The values of `StageName`, coded by their position: a value is only ever added at the end.
constexpr std::array stage_placements = {
    StagePlacement{"", "Main"},
    StagePlacement{"build", "Build"},
    StagePlacement{"probe", "Probe"},
    StagePlacement{"partial aggregation", "PartialAggregation"},
    StagePlacement{"final aggregation", "FinalAggregation"},
    StagePlacement{"scatter by partition", "ScatterByPartition"},
    StagePlacement{"sorting", "Sorting"},
    StagePlacement{"merge sorted streams", "MergeSortedStreams"},
    StagePlacement{"finish sort", "FinishSort"},
    StagePlacement{"read & aggregate", "ReadAndAggregate"},
    StagePlacement{"replacing merge", "ReplacingMerge"},
};

/// An `Enum8` type name with these values, coded by their position.
/// The values are coded by their position. `absent`, the value that stands for none, such as `None`,
/// is left out of the type, and the `Nullable` field that would hold it is absent instead; the others keep their codes.
String enumTypeName(const VectorWithMemoryTracking<std::string_view> & values, std::string_view absent = {})
{
    String result = "Enum8(";
    bool first = true;
    for (size_t i = 0; i < values.size(); ++i)
    {
        if (!absent.empty() && values[i] == absent)
            continue;
        result += fmt::format("{}'{}' = {}", first ? "" : ", ", values[i], i);
        first = false;
    }
    return result + ")";
}

template <typename E>
VectorWithMemoryTracking<std::string_view> enumValueNames()
{
    VectorWithMemoryTracking<std::string_view> result;
    for (const auto value : magic_enum::enum_values<E>())
    {
        /// The code of a value in the column is its position, which has to be its code in C++.
        chassert(static_cast<size_t>(value) == result.size());
        result.push_back(magic_enum::enum_name(value));
    }
    return result;
}

/// The runtime filter kinds, after `None` for a filter that replaced no other.
/// The value of `E` that the step reports as `reported`.
template <typename E>
std::optional<E> enumOfReported(std::string_view reported)
{
    for (const auto value : magic_enum::enum_values<E>())
        if (toString(value) == reported)
            return value;
    return std::nullopt;
}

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

std::string_view joinSideOfStage(std::string_view name)
{
    if (name == "build")
        return "Build";
    if (name == "probe")
        return "Probe";
    return {};
}

std::string_view aggregationFieldOfStage(std::string_view name)
{
    if (name.empty())
        return "Main";
    if (name == "partial aggregation")
        return "Partial";
    if (name == "final aggregation")
        return "Final";
    return {};
}

bool isDerivedMetric(MetricGroupKey group, MetricKey key)
{
    switch (key)
    {
        case MetricKey::TimeShare:
        case MetricKey::SortTimeShare:
        case MetricKey::MatchRate:
        case MetricKey::QError:
        case MetricKey::PassRate:
            return true;
        case MetricKey::Actual:
            return group == MetricGroupKey::Output;
        default:
            return false;
    }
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

String stageNameEnumType()
{
    VectorWithMemoryTracking<std::string_view> values;
    for (const auto & placement : stage_placements)
        values.push_back(placement.value);
    return enumTypeName(values);
}

String indexTypeEnumType()
{
    return enumTypeName(enumValueNames<PlanIndexType>());
}

String runtimeFilterEnumType(MetricKey key)
{
    switch (key)
    {
        case MetricKey::FilterType: return enumTypeName(enumValueNames<RuntimeFilterKind>());
        /// A filter that was not disabled has no reason, and one that replaced none no replaced type.
        case MetricKey::Reason: return enumTypeName(enumValueNames<RuntimeFilterDisabledReason>(), "None");
        case MetricKey::ReplacedFilterType: return enumTypeName(enumValueNames<RuntimeFilterKind>());
        default: throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The metric `{}` is not an enum of a runtime filter", toString(key));
    }
}

String runtimeFilterValueToColumn(MetricKey key, std::string_view reported)
{
    std::optional<std::string_view> stored;
    switch (key)
    {
        case MetricKey::FilterType:
        case MetricKey::ReplacedFilterType:
            if (const auto kind = enumOfReported<RuntimeFilterKind>(reported))
                stored = magic_enum::enum_name(*kind);
            break;
        case MetricKey::Reason:
            if (const auto reason = enumOfReported<RuntimeFilterDisabledReason>(reported))
                stored = magic_enum::enum_name(*reason);
            break;
        default:
            break;
    }
    if (!stored)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The value `{}` of the metric `{}` of a runtime filter has no value in the query plan column", reported, toString(key));
    return String(*stored);
}

String runtimeFilterValueFromColumn(MetricKey key, std::string_view stored)
{
    switch (key)
    {
        case MetricKey::FilterType:
        case MetricKey::ReplacedFilterType:
            if (const auto kind = magic_enum::enum_cast<RuntimeFilterKind>(stored))
                return String(toString(*kind));
            /// `None` of `ReplacedFilterType`: the filter replaced no other.
            return {};
        case MetricKey::Reason:
            if (const auto reason = magic_enum::enum_cast<RuntimeFilterDisabledReason>(stored))
                return String(toString(*reason));
            return {};
        default:
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The metric `{}` is not an enum of a runtime filter", toString(key));
    }
}

}
