#include <Processors/QueryPlan/Profiling/Render/FlatJSONPlanRenderer.h>

#include <Common/Exception.h>
#include <Common/DequeWithMemoryTracking.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <Formats/FormatSettings.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/convertFieldToType.h>
#include <Processors/QueryPlan/PlanStepIndex.h>
#include <Processors/QueryPlan/Profiling/Capture/CapturedPlan.h>
#include <Processors/QueryPlan/Profiling/Render/PlanJSONKeys.h>
#include <Processors/QueryPlan/Profiling/PlanStatisticsLayout.h>
#include <base/EnumReflection.h>

#include <fmt/format.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <string_view>
#include <variant>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
}

namespace
{

/// The layout of the document. `{step}` is what every step has, whichever array it is in, `{stages}`
/// the stages of a step other than a join or an aggregation, which have their stages as named fields,
/// `{stage_fields}` the fields of a stage, and the `{..._enum}` the `Enum` types, built from the C++
/// enums of their values, which the document holds as their names.
///
/// A field that a step can lack, because it does not apply to the step or was not collected, is
/// `Nullable`, and left out of the document when absent. A tuple whose fields are absent together is
/// `Nullable` as a whole. A field every step has, such as its rows and bytes, or the bytes it
/// spilled, which are 0 when it did not spill, is not, and is always written.
constexpr std::string_view type_template =
    "Tuple("
        "Version UInt64, "
        "Root UInt64, "
        "ExecutionTimeNs Nullable(UInt64), "
        "MaxThreads Nullable(UInt64), "
        /// Only when the work intervals were collected.
        "ExecutionTimeBreakdown Nullable(Tuple(InStepsNs UInt64, OutsideStepsNs UInt64, IdleNs UInt64)), "
        /// The statistics collected beyond the default ones, so that a reader can tell one that was
        /// not collected from one that came out zero.
        "Collected Tuple(Time Bool, JoinMatches Bool), "

        /// Every step that is not a join or an aggregation.
        "Nodes Array(Tuple("
            "{step}, "
            "{stages})), "

        "Joins Array(Tuple("
            "{step}, "
            "Kind LowCardinality(String), "
            "Strictness LowCardinality(String), "
            "Algorithm LowCardinality(Nullable(String)), "
            /// The stage of a join without named stages, such as a full sorting merge join.
            "Main Nullable(Tuple({stage_fields})), "
            /// The sides of a join by their role: it builds from one side, such as a hash table, and
            /// probes it with the rows of the other. Each holds the stage of that role and what the join
            /// reported about the side. The fields of its stage are absent when the stage did not run.
            "Build Tuple("
                "Child Nullable(UInt64), {nullable_stage_fields}, SortTimeNs Nullable(UInt64), RowsEstimated Nullable(Float64), "
                "Rows Nullable(UInt64), Matched Nullable(UInt64), Fanout Nullable(Float64), "
                "Size Nullable(UInt64), Blocks Nullable(UInt64), Storage LowCardinality(Nullable(String)), Spilled UInt64, "
                "InputColumns Nullable(String)), "
            "Probe Tuple("
                "Child Nullable(UInt64), {nullable_stage_fields}, SortTimeNs Nullable(UInt64), RowsEstimated Nullable(Float64), "
                "Rows Nullable(UInt64), Matched Nullable(UInt64), Fanout Nullable(Float64), "
                "Spilled UInt64, InputColumns Nullable(String)), "
            "HashTable Nullable(Tuple(UniqueKeys Nullable(UInt64), Memory Nullable(UInt64), Buckets Nullable(UInt64), Rehashes Nullable(UInt64))), "
            "Buffer Nullable(Tuple(Memory Nullable(UInt64), Compressed Nullable(Bool))), "
            /// The estimates of the join-order optimizer are absent when there is none.
            "Cost Tuple(Estimated Nullable(Float64), Actual Nullable(UInt64)), "
            "Selectivity Tuple(EstimatedNDV Nullable(Float64), ActualCartesian Nullable(Float64)), "
            "Output Tuple(Estimated Nullable(Float64)))), "

        "Aggregations Array(Tuple("
            "{step}, "
            /// The stage of a step without named stages: `MergingAggregatedStep`.
            "Main Nullable(Tuple({stage_fields})), "
            /// The stages of an `AggregatingStep`: aggregating the input into states, and merging them.
            "Partial Nullable(Tuple({stage_fields})), "
            "Final Nullable(Tuple({stage_fields})), "
            /// The peak memory of the aggregation states, tracked by an aggregation in a hash table and not by,
            /// for example, one in order of the sorting key or one read from a projection.
            "MemoryBytes Nullable(UInt64))), "

        /// One row per index a `ReadFromMergeTree` applied, in the order it applied them.
        "Indexes Array(Tuple("
            "NodeId UInt64, "
            "Type {index_type_enum}, "
            /// The name of a skip index.
            "Name LowCardinality(Nullable(String)), "
            /// What the index started from: what the one before it left, or, for the first, what the read
            /// started from, when the read reports it.
            "InitialParts Nullable(UInt64), "
            "SelectedParts UInt64, "
            "InitialGranules Nullable(UInt64), "
            "SelectedGranules UInt64)), "

        /// One row per projection a `ReadFromMergeTree` analysed.
        "Projections Array(Tuple("
            "NodeId UInt64, "
            "Name LowCardinality(String), "
            "SelectedParts UInt64, "
            "SelectedMarks UInt64, "
            "SelectedRanges UInt64, "
            "SelectedRows UInt64, "
            "FilteredParts UInt64)), "

        /// One row per runtime filter that was built, keyed by the step that built it, which is in `Nodes`.
        "RuntimeFilters Array(Tuple("
            "NodeId UInt64, "
            "Type {filter_type_enum}, "
            "Reason Nullable({filter_reason_enum}), "
            "Replaced Nullable({filter_replaced_enum}), "
            "UniqueKeys Nullable(UInt64), "
            "Size Nullable(UInt64), "
            "SetBits Nullable(Float64), "
            "Probe Tuple(RowsChecked UInt64, RowsPassed UInt64, RowsSkipped UInt64, RowsBeforeReady UInt64))))";

constexpr std::string_view step_template =
    "NodeId UInt64, "
    "NodeType LowCardinality(String), "
    "Children Array(UInt64), "
    /// Absent when the step has no statistics, as in the plan of a query that threw.
    "Statistics Nullable(Tuple("
        "IO Tuple(InputRows UInt64, OutputRows UInt64, InputBytes UInt64, OutputBytes UInt64), "
        /// Only when the work intervals were collected.
        "Time Nullable(Tuple(StepTimeNs UInt64, BranchTimeNs UInt64)), "
        "Concurrency Nullable(Tuple("
            "Step Nullable(Tuple(Numerator Float64, Denominator Float64)), "
            "Branch Nullable(Tuple(Numerator Float64, Denominator Float64)))), "
        /// The compressed bytes the step wrote to temporary files; zero when it did not spill.
        "Spilled UInt64))";

/// One element per stage that ran.
constexpr std::string_view stages_template = "Stages Array(Tuple(Name {stage_name_enum}, {stage_fields}))";

/// The fields of a stage that ran. `WallClockTimeNs` only with `log_query_plans_stage_time`, and
/// `ProcessorTimeNs` only when the processors were timed.
constexpr std::string_view stage_fields
    = "WallClockTimeNs Nullable(UInt64), GroupId UInt64, Processors UInt64, "
      "ProcessorTimeNs Nullable(Tuple(Min UInt64, Median UInt64, Max UInt64, Sum UInt64))";

/// The same, for a stage that is a field of a side of a join, which is there whether the stage ran or
/// not: all of them are absent when it did not.
constexpr std::string_view nullable_stage_fields
    = "WallClockTimeNs Nullable(UInt64), GroupId Nullable(UInt64), Processors Nullable(UInt64), "
      "ProcessorTimeNs Nullable(Tuple(Min UInt64, Median UInt64, Max UInt64, Sum UInt64))";

DataTypePtr makeLayout()
{
    const String stages = fmt::format(
        fmt::runtime(stages_template), fmt::arg("stage_name_enum", stageNameEnumType()), fmt::arg("stage_fields", stage_fields));
    const String type_name = fmt::format(
        fmt::runtime(type_template),
        fmt::arg("step", step_template),
        fmt::arg("stages", stages),
        fmt::arg("stage_fields", stage_fields),
        fmt::arg("nullable_stage_fields", nullable_stage_fields),
        fmt::arg("index_type_enum", indexTypeEnumType()),
        fmt::arg("filter_type_enum", runtimeFilterEnumType(MetricKey::FilterType)),
        fmt::arg("filter_reason_enum", runtimeFilterEnumType(MetricKey::Reason)),
        fmt::arg("filter_replaced_enum", runtimeFilterEnumType(MetricKey::ReplacedFilterType)));
    return DataTypeFactory::instance().get(type_name);
}

/** A value of the document under construction, addressed by the names of its fields.
  *
  * The names are checked against the layout only once the value is complete, in `writeJSON`. A name
  * the layout has no field for is a statistic added to the plan without a place in the document: it
  * throws, so that the server log names it rather than the plan silently losing it; the row then has
  * no plan, and the query itself does not fail (see `attachQueryPlan`).
  */
class PlanValue
{
public:
    /// The value of the field at `path`, the names of the fields from this one down separated by dots.
    PlanValue & at(std::string_view path)
    {
        PlanValue * current = this;
        while (!path.empty())
        {
            const size_t dot = path.find('.');
            current = &current->child(path.substr(0, dot));
            path = dot == std::string_view::npos ? std::string_view{} : path.substr(dot + 1);
        }
        return *current;
    }

    /// A field is set once: a second value for it would be a statistic reported twice, of which one
    /// would be lost without a trace.
    void set(std::string_view path, Field field_value)
    {
        auto & target = at(path);
        if (target.value)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The field `{}` of the query plan is set twice", path);
        target.value = std::move(field_value);
    }

    /// Marks a tuple as there even if none of its fields is set, so that it is not left out.
    void markPresent() { present = true; }

    /// A new element of the array of tuples at `path`.
    PlanValue & append(std::string_view path)
    {
        auto & array = at(path);
        array.is_array = true;
        return array.elements.emplace_back();
    }

    /// Whether the value is left out of the document, as a field of type `type`: a `Nullable` field
    /// that is not set, or an empty array. An untyped `JSON` column infers the type of an empty array
    /// as an array of strings, which would give the same path a second type.
    [[nodiscard]] bool isAbsent(const IDataType & type) const
    {
        if (type.isNullable() || type.isLowCardinalityNullable())
            return !value && fields.empty() && !is_array && !present;
        if (isArray(type))
            return elements.empty() && (!value || value->safeGet<Array>().empty());
        return false;
    }

    /// Writes the value as a field of type `type`. A field of a tuple that is not set takes the
    /// default of its type, unless it is absent.
    void writeJSON(const IDataType & type, std::string_view name, WriteBuffer & out) const
    {
        const auto & nested_type = *removeNullable(removeLowCardinality(type.getPtr()));

        if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&nested_type))
        {
            writeTuple(*tuple_type, name, out);
            return;
        }

        if (is_array)
        {
            const auto * array_type = typeid_cast<const DataTypeArray *>(&nested_type);
            if (!array_type)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The field `{}` of the query plan is not an array", name);

            writeChar('[', out);
            for (auto it = elements.begin(); it != elements.end(); ++it)
            {
                if (it != elements.begin())
                    writeChar(',', out);
                it->writeJSON(*array_type->getNestedType(), name, out);
            }
            writeChar(']', out);
            return;
        }

        if (!fields.empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The field `{}` of the query plan is not a tuple", name);

        if (!value)
        {
            writeLeaf(nested_type.getDefault(), nested_type, name, out);
            return;
        }

        /// A `UInt64` too large for a `Float64` to hold exactly is still the best a `Float64` can say.
        const Field converted
            = convertFieldToTypeOrThrow(*value, nested_type, /*from_type_hint=*/ nullptr, /*format_settings=*/ {}, /*convert_inexact_floats=*/ true);
        writeLeaf(converted, nested_type, name, out);
    }

private:
    PlanValue & child(std::string_view name)
    {
        const auto it = std::ranges::find(fields, name, &std::pair<String, PlanValue>::first);
        if (it != fields.end())
            return it->second;
        return fields.emplace_back(String(name), PlanValue{}).second;
    }

    void writeTuple(const DataTypeTuple & type, std::string_view name, WriteBuffer & out) const
    {
        if (value || is_array)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The field `{}` of the query plan is a tuple", name);

        for (const auto & [field_name, _] : fields)
            if (!type.tryGetPositionByName(field_name))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "The query plan has no field `{}` in `{}`", field_name, name.empty() ? "query_plan" : name);

        static const PlanValue unset;
        const auto & element_types = type.getElements();
        const auto & element_names = type.getElementNames();

        writeChar('{', out);
        bool first = true;
        for (size_t i = 0; i < element_types.size(); ++i)
        {
            const auto it = std::ranges::find(fields, element_names[i], &std::pair<String, PlanValue>::first);
            const PlanValue & element = it == fields.end() ? unset : it->second;
            if (element.isAbsent(*element_types[i]))
                continue;

            if (!first)
                writeChar(',', out);
            first = false;
            writeJSONString(element_names[i], out, format_settings);
            writeChar(':', out);
            element.writeJSON(*element_types[i], name.empty() ? element_names[i] : fmt::format("{}.{}", name, element_names[i]), out);
        }
        writeChar('}', out);
    }

    /// A value of a field that is neither a tuple nor an array of tuples.
    static void writeLeaf(const Field & leaf, const IDataType & type, std::string_view name, WriteBuffer & out)
    {
        if (const auto * array_type = typeid_cast<const DataTypeArray *>(&type))
        {
            const auto & nested_type = *removeNullable(removeLowCardinality(array_type->getNestedType()));
            writeChar('[', out);
            const auto & array = leaf.safeGet<Array>();
            for (auto it = array.begin(); it != array.end(); ++it)
            {
                if (it != array.begin())
                    writeChar(',', out);
                writeLeaf(*it, nested_type, name, out);
            }
            writeChar(']', out);
            return;
        }

        if (const auto * enum_type = typeid_cast<const DataTypeEnum8 *>(&type))
        {
            writeJSONString(enum_type->getNameForValue(static_cast<Int8>(leaf.safeGet<Int64>())), out, format_settings);
            return;
        }

        if (isBool(type.getPtr()))
        {
            const bool flag = leaf.getType() == Field::Types::Bool ? leaf.safeGet<bool>() : leaf.safeGet<UInt64>() != 0;
            writeCString(flag ? "true" : "false", out);
            return;
        }

        switch (leaf.getType())
        {
            case Field::Types::UInt64:
                writeIntText(leaf.safeGet<UInt64>(), out);
                return;
            case Field::Types::Int64:
                writeIntText(leaf.safeGet<Int64>(), out);
                return;
            case Field::Types::String:
                writeJSONString(leaf.safeGet<String>(), out, format_settings);
                return;
            case Field::Types::Float64:
                writeFloat(leaf.safeGet<Float64>(), name, out);
                return;
            default:
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The field `{}` of the query plan has a value of an unexpected type: {}", name, leaf.dump());
        }
    }

    /// A whole number is written with a fraction, `3.0`, so that an untyped `JSON` column infers
    /// `Float64` for every value of the path, and not `Int64` for some.
    static void writeFloat(Float64 number, std::string_view name, WriteBuffer & out)
    {
        if (!std::isfinite(number))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The field `{}` of the query plan is not a finite number: {}", name, number);

        std::array<char, 64> buffer;
        const auto * const end = fmt::format_to(buffer.data(), "{}", number);
        const std::string_view text(buffer.data(), end);
        out.write(text.data(), text.size());
        if (text.find_first_of(".e") == std::string_view::npos)
            writeCString(".0", out);
    }

    /// The defaults: `quote_64bit_integers` is off, so the numbers stay numbers.
    static inline const FormatSettings format_settings{};

    std::optional<Field> value;
    bool present = false;
    /// A handful of fields per tuple, so a lookup is a scan. Deques, so that a field or an element
    /// stays where it is while others are added: the writer holds on to several at once.
    DequeWithMemoryTracking<std::pair<String, PlanValue>> fields;
    bool is_array = false;
    DequeWithMemoryTracking<PlanValue> elements;
};

/// Empty for a metric the step did not collect, whose field is then absent, or has the default of its type.
std::optional<Field> metricToField(const StepMetric & metric)
{
    return std::visit([&](const auto & concrete) -> std::optional<Field>
    {
        using T = std::decay_t<decltype(concrete)>;
        if constexpr (std::is_same_v<T, std::monostate>)
            return std::nullopt;
        else if constexpr (std::is_same_v<T, std::string>)
        {
            /// Reported as text, for the display; the column has a `Bool` for it.
            if (metric.key == MetricKey::Compressed)
            {
                if (concrete != "yes" && concrete != "no")
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unexpected value `{}` of the metric `Compressed`", concrete);
                return Field(concrete == "yes");
            }
            return Field(concrete);
        }
        else if constexpr (std::is_same_v<T, Fraction>)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The metric `{}` is a fraction, which only `Concurrency` reports", toString(metric.key));
        else
            return Field(concrete);
    }, metric.value);
}

/// The array a step is a row of.
std::string_view arrayOf(CapturedStepKind kind)
{
    switch (kind)
    {
        case CapturedStepKind::Other: return PlanJSONKeys::nodes;
        case CapturedStepKind::Join: return PlanStatisticsTarget::join;
        case CapturedStepKind::Aggregation: return PlanStatisticsTarget::aggregation;
    }
}

/// Builds the document of one plan.
class PlanDocumentWriter
{
public:
    void write(const CapturedPlan & captured, WriteBuffer & out)
    {
        stage_time = captured.collected.stage_time;

        PlanValue root;
        root.set(PlanJSONKeys::version, FlatJSONPlanRenderer::VERSION);
        root.set(PlanJSONKeys::root, captured.root_id);
        if (captured.execution_time_ns)
            root.set(PlanJSONKeys::execution_time_ns, *captured.execution_time_ns);
        if (captured.max_threads)
            root.set(PlanJSONKeys::max_threads, *captured.max_threads);
        if (const auto & breakdown = captured.execution_time_breakdown)
        {
            auto & target = root.at(PlanJSONKeys::execution_time_breakdown);
            target.set(PlanJSONKeys::in_steps_ns, breakdown->in_steps_ns);
            target.set(PlanJSONKeys::outside_steps_ns, breakdown->outside_steps_ns);
            target.set(PlanJSONKeys::idle_ns, breakdown->idle_ns);
        }
        auto & collected = root.at(PlanJSONKeys::collected);
        collected.set(PlanJSONKeys::collected_time, captured.collected.work_intervals);
        collected.set(PlanJSONKeys::collected_join_matches, captured.collected.join_matches);

        for (const auto & step : captured.nodes)
            writeStep(root, step);

        root.writeJSON(*FlatJSONPlanRenderer::getLayout(), "", out);
    }

private:
    /// Where the statistics of one step go.
    struct StepTargets
    {
        PlanValue & root;
        const CapturedStep & step;
        /// Its row in `Nodes`, `Joins` or `Aggregations`.
        PlanValue & row;
        /// The element of its `Statistics`.
        PlanValue & common;
        /// Its row in `RuntimeFilters`, added once the step reports a runtime filter.
        PlanValue * runtime_filter = nullptr;
    };

    void writeStep(PlanValue & root, const CapturedStep & step)
    {
        auto & row = root.append(arrayOf(step.kind));
        row.set(PlanJSONKeys::node_id, step.id);
        row.set(PlanJSONKeys::node_type, step.type);

        Array children;
        children.reserve(step.children.size());
        for (const auto child : step.children)
            children.push_back(child);
        row.set(PlanJSONKeys::children, std::move(children));

        if (step.join)
        {
            row.set(PlanJSONKeys::join_kind, step.join->kind);
            row.set(PlanJSONKeys::join_strictness, step.join->strictness);
            /// An input that is not a step, such as the storage of a `FilledJoin`, has no `NodeId`.
            if (step.join->build_child != PlanStepIndex::NONE)
                row.set(PlanJSONKeys::build_child, step.join->build_child);
            if (step.join->probe_child != PlanStepIndex::NONE)
                row.set(PlanJSONKeys::probe_child, step.join->probe_child);
        }

        if (step.statistics)
        {
            auto & common = row.at(PlanJSONKeys::statistics);
            common.markPresent();
            StepTargets targets{.root = root, .step = step, .row = row, .common = common};
            writeStatistics(targets, *step.statistics);
        }

        writeIndexes(root, step);
        writeProjections(root, step);
    }

    /// The tuple a group, or what a join reported about a stage, goes to.
    static PlanValue & targetOf(StepTargets & targets, std::string_view target, std::string_view what)
    {
        if (target == PlanStatisticsTarget::common)
            return targets.common;

        if (target == PlanStatisticsTarget::runtime_filter)
        {
            if (!targets.runtime_filter)
            {
                targets.runtime_filter = &targets.root.append(PlanStatisticsTarget::runtime_filter);
                targets.runtime_filter->set(PlanJSONKeys::node_id, targets.step.id);
            }
            return *targets.runtime_filter;
        }

        /// A statistic of a kind of step, reported by a step that is not of that kind.
        if (target != arrayOf(targets.step.kind))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The step `{}` reports `{}`, which the query plan has a place for in `{}` only, but the step is in `{}`",
                targets.step.type, what, target, arrayOf(targets.step.kind));
        return targets.row;
    }

    void writeStatistics(StepTargets & targets, const AnalyzedStepData & data)
    {
        /// The bytes come from its `Spill` group, and from the bytes a partial merge join flushed from
        /// its build side, which it reports with that side instead.
        UInt64 spilled = 0;

        for (const auto & group : data.step_metric_groups)
        {
            /// The work intervals were not collected, and the group holds placeholders.
            if ((group.key == MetricGroupKey::Time || group.key == MetricGroupKey::Concurrency) && !hasCollectedMetrics(group))
                continue;

            switch (group.key)
            {
                case MetricGroupKey::Time:
                    writeTime(targets.common, group);
                    break;
                case MetricGroupKey::Concurrency:
                    writeConcurrency(targets.common, group);
                    break;
                case MetricGroupKey::Spill:
                    spilled += writeSpill(targets, group, data.join_sides_swapped);
                    break;
                default:
                    spilled += writeGroup(targets, group, data.join_sides_swapped);
                    break;
            }
        }

        if (spilled)
            targets.common.set(placementOf(MetricGroupKey::Spill).field, spilled);

        if (!data.join_algorithm.empty())
            targetOf(targets, PlanStatisticsTarget::join, "the algorithm of a join").set(PlanJSONKeys::join_algorithm, data.join_algorithm);

        for (const auto & stage : data.stage_reports)
            writeStage(targets, stage);
    }

    /// A value to store for the metric: empty when the step did not collect it, or when it is derived.
    std::optional<Field> valueOf(MetricGroupKey group, const StepMetric & metric, std::string_view target)
    {
        if (isDerivedMetric(group, metric.key))
            return std::nullopt;

        auto value = metricToField(metric);
        if (value && value->getType() == Field::Types::String && target == PlanStatisticsTarget::runtime_filter
            && (metric.key == MetricKey::FilterType || metric.key == MetricKey::Reason || metric.key == MetricKey::ReplacedFilterType))
            return runtimeFilterValueToColumn(metric.key, value->safeGet<String>());

        return value;
    }

    /// Returns the bytes the group reports spilled from a side of a join.
    UInt64 writeGroup(StepTargets & targets, const MetricGroup & group, bool join_sides_swapped)
    {
        const auto & placement = joinSidePlacement(group.key, join_sides_swapped);
        auto & target = targetOf(targets, placement.target, toString(group.key)).at(placement.field);

        UInt64 spilled = 0;
        for (const auto & metric : group.metrics)
        {
            auto value = valueOf(group.key, metric, placement.target);
            if (!value)
                continue;

            if (placement.single_value)
            {
                if (metric.key != *placement.single_value || group.metrics.size() != 1)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "The metric group `{}` is stored as a single value, but has the metric `{}`",
                        toString(group.key), toString(metric.key));
                target.set("", std::move(*value));
            }
            else
            {
                if (metric.key == MetricKey::Unnamed)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "The metric group `{}` has an unnamed metric, which the query plan has no field for",
                        toString(group.key));
                if (metric.key == MetricKey::Spilled)
                    spilled += spilledBytes(metric);
                target.set(fieldName(metric.key), std::move(*value));
            }
        }
        return spilled;
    }

    /// For a join, the bytes it spilled from each side, as `Spilled` of `Build` and `Probe`. Returns the
    /// bytes the step spilled, which go to `Statistics.Spilled`.
    static UInt64 writeSpill(StepTargets & targets, const MetricGroup & group, bool join_sides_swapped)
    {
        UInt64 spilled = 0;
        for (const auto & metric : group.metrics)
        {
            switch (metric.key)
            {
                /// The `yes`/`no` summary a join puts first in the group, for the display. It is `yes`
                /// exactly when the bytes that follow are not zero.
                case MetricKey::Unnamed:
                {
                    const auto * text = std::get_if<std::string>(&metric.value);
                    if (!text || (*text != "yes" && *text != "no"))
                        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unexpected value of the summary of the `Spill` group");
                    break;
                }
                case MetricKey::Spilled:
                    spilled += spilledBytes(metric);
                    break;
                /// Named by the children of the step, as the `Left` and `Right` groups are.
                case MetricKey::LeftSpilled:
                case MetricKey::RightSpilled:
                {
                    spilled += spilledBytes(metric);
                    const auto side = metric.key == MetricKey::LeftSpilled ? MetricGroupKey::Left : MetricGroupKey::Right;
                    const auto & placement = joinSidePlacement(side, join_sides_swapped);
                    if (auto value = metricToField(metric))
                        targetOf(targets, placement.target, toString(metric.key)).at(placement.field).set(fieldName(MetricKey::Spilled), std::move(*value));
                    break;
                }
                default:
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "The `Spill` group has the metric `{}`, which the query plan has no field for", toString(metric.key));
            }
        }
        return spilled;
    }

    static UInt64 spilledBytes(const StepMetric & metric)
    {
        return std::visit([&](const auto & value) -> UInt64
        {
            using T = std::decay_t<decltype(value)>;
            if constexpr (std::is_same_v<T, std::monostate>)
                return 0;
            else if constexpr (std::is_integral_v<T>)
                return value;
            else
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The spilled bytes `{}` are not a number", toString(metric.key));
        }, metric.value);
    }

    /// The group holds the time of the step, its share of the query's time, and then the same for its
    /// branch, under repeating metric keys. The shares are derived, and not stored.
    static void writeTime(PlanValue & common, const MetricGroup & group)
    {
        if (group.metrics.size() != 4)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unexpected layout of the `Time` group: {} metrics", group.metrics.size());

        constexpr std::array<std::pair<size_t, std::string_view>, 2> times{{
            {0, PlanJSONKeys::step_time_ns}, {2, PlanJSONKeys::branch_time_ns}}};
        auto & time = common.at(placementOf(MetricGroupKey::Time).field);
        for (const auto & [position, name] : times)
            if (auto value = metricToField(group.metrics[position]))
                time.set(name, std::move(*value));
    }

    /// The group holds the concurrency of the step and then that of its branch, each a fraction.
    static void writeConcurrency(PlanValue & common, const MetricGroup & group)
    {
        if (group.metrics.size() != 2)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unexpected layout of the `Concurrency` group: {} metrics", group.metrics.size());

        constexpr std::array<std::string_view, 2> names{PlanJSONKeys::step, PlanJSONKeys::branch};
        auto & concurrency = common.at(placementOf(MetricGroupKey::Concurrency).field);
        for (size_t i = 0; i < names.size(); ++i)
        {
            const auto & value = group.metrics[i].value;
            if (std::holds_alternative<std::monostate>(value))
                continue;
            const auto * fraction = std::get_if<Fraction>(&value);
            if (!fraction)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "A metric of the `Concurrency` group is not a fraction");
            auto & target = concurrency.at(names[i]);
            target.set(PlanJSONKeys::numerator, fraction->numerator);
            target.set(PlanJSONKeys::denominator, fraction->denominator);
        }
    }

    /// A join has its stages as named fields: `Main`, and those of its sides, `Build` and `Probe`, which
    /// they share with what it reported about the side. An aggregation too: `Main`, `Partial` and `Final`.
    /// Any other step has an element of `Stages` each.
    PlanValue & stageTarget(StepTargets & targets, const AnalyzedStage & stage)
    {
        const auto & placement = placementOfStage(stage.name);
        if (targets.step.kind == CapturedStepKind::Aggregation)
        {
            const auto field = aggregationFieldOfStage(stage.name);
            if (field.empty())
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "The aggregation step `{}` reports a stage `{}`, which the query plan has no place for", targets.step.type, stage.name);
            return targets.row.at(field);
        }

        if (targets.step.kind != CapturedStepKind::Join)
        {
            auto & target = targets.row.append(PlanJSONKeys::stages);
            target.set(PlanJSONKeys::name, String(placement.value));
            return target;
        }

        if (placement.value != PlanJSONKeys::main_stage && joinSideOfStage(stage.name).empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The join step `{}` reports a stage `{}`, which the query plan has no place for", targets.step.type, stage.name);
        return targets.row.at(placement.value);
    }

    void writeStage(StepTargets & targets, const AnalyzedStage & stage)
    {
        auto & target = stageTarget(targets, stage);
        if (stage_time)
            target.set(PlanJSONKeys::wall_clock_time_ns, stage.wall_clock_time_ns);
        target.set(PlanJSONKeys::group_id, stage.group_id);
        target.set(PlanJSONKeys::processors, stage.total_num_processors);

        auto & processor_time = target.at(PlanJSONKeys::processor_time_ns);
        for (const auto & metric : stage.processor_distribution)
            if (auto value = metricToField(metric))
                processor_time.set(fieldName(metric.key), std::move(*value));

        /// What a join reported about one of its stages, such as the time a merge join spent sorting
        /// in it, which is a field of the side of the join the stage belongs to.
        if (stage.inline_metrics.empty())
            return;
        const auto side = joinSideOfStage(stage.name);
        if (side.empty() || targets.step.kind != CapturedStepKind::Join)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The step `{}` reports metrics of its stage `{}`, which the query plan has no place for", targets.step.type, stage.name);
        const auto group = side == PlanJSONKeys::build ? MetricGroupKey::Build : MetricGroupKey::Probe;
        for (const auto & metric : stage.inline_metrics)
            if (auto value = valueOf(group, metric, PlanStatisticsTarget::join))
                target.set(fieldName(metric.key), std::move(*value));
    }

    void writeIndexes(PlanValue & root, const CapturedStep & step)
    {
        const auto & indexes = step.indexes;
        for (size_t i = 0; i < indexes.size(); ++i)
        {
            const auto & stat = indexes[i];
            /// Nothing was applied.
            if (stat.type == PlanIndexType::None)
                continue;

            auto & index = root.append(PlanJSONKeys::indexes);
            index.set(PlanJSONKeys::node_id, step.id);
            index.set(PlanJSONKeys::type, String(magic_enum::enum_name(stat.type)));
            if (!stat.name.empty())
                index.set(PlanJSONKeys::name, stat.name);

            /// What an index started from is what the entry before it left: the index before it, or the
            /// `None` entry of what the read started from.
            if (i)
            {
                index.set(PlanJSONKeys::index_initial_parts, indexes[i - 1].num_parts_after);
                index.set(PlanJSONKeys::index_initial_granules, indexes[i - 1].num_granules_after);
            }
            index.set(PlanJSONKeys::index_selected_parts, stat.num_parts_after);
            index.set(PlanJSONKeys::index_selected_granules, stat.num_granules_after);
        }
    }

    void writeProjections(PlanValue & root, const CapturedStep & step)
    {
        for (const auto & stat : step.projections)
        {
            auto & projection = root.append(PlanJSONKeys::projections);
            projection.set(PlanJSONKeys::node_id, step.id);
            projection.set(PlanJSONKeys::name, stat.name);
            projection.set(PlanJSONKeys::index_selected_parts, stat.selected_parts);
            projection.set(PlanJSONKeys::projection_selected_marks, stat.selected_marks);
            projection.set(PlanJSONKeys::projection_selected_ranges, stat.selected_ranges);
            projection.set(PlanJSONKeys::projection_selected_rows, stat.selected_rows);
            projection.set(PlanJSONKeys::projection_filtered_parts, stat.filtered_parts);
        }
    }

    /// Whether the wall clock of the stages was measured, `log_query_plans_stage_time`.
    bool stage_time = false;
};

}

DataTypePtr FlatJSONPlanRenderer::getLayout()
{
    static const DataTypePtr layout = makeLayout();
    return layout;
}

void FlatJSONPlanRenderer::render(const CapturedPlan & captured, WriteBuffer & out)
{
    PlanDocumentWriter().write(captured, out);
}

}
