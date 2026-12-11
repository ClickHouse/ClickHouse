#include <Processors/QueryPlan/Profiling/QueryPlanLogColumn.h>

#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeTuple.h>
#include <Interpreters/convertFieldToType.h>
#include <Processors/QueryPlan/Profiling/Capture/CapturedPlan.h>
#include <Processors/QueryPlan/Profiling/Render/PlanJSONKeys.h>
#include <Processors/QueryPlan/Profiling/PlanStatisticsLayout.h>

#include <fmt/format.h>

#include <algorithm>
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

/// The type of the column. `{stage}` is the tuple of one stage of a step, and `{stage_fields}` its
/// fields, which a side of a join starts with.
constexpr std::string_view type_template =
    "Tuple("
        "Version UInt32, "
        "Root UInt64, "
        "ExecutionTimeNs UInt64, "
        "MaxThreads UInt64, "
        /// Only when the work intervals were collected.
        "ExecutionTimeBreakdown Tuple(InStepsNs UInt64, OutsideStepsNs UInt64, IdleNs UInt64), "
        /// The statistics collected beyond the default ones, so that a reader can tell one that was
        /// not collected from one that came out zero.
        "Collected Tuple(Time Bool, JoinMatches Bool), "
        "Output Array(String), "
        "Nodes Array(Tuple("
            "NodeId UInt64, "
            "NodeType LowCardinality(String), "
            "Description String, "
            "Details Array(String), "
            "Children Array(UInt64), "
            "Statistics Tuple("
                /// What every step reports.
                "IO Tuple(InputRows UInt64, OutputRows UInt64, InputBytes UInt64, OutputBytes UInt64), "
                "Time Tuple(StepTimeNs UInt64, StepTimeShare Float64, BranchTimeNs UInt64, BranchTimeShare Float64), "
                "Concurrency Tuple("
                    "Step Tuple(Numerator Float64, Denominator Float64), "
                    "Branch Tuple(Numerator Float64, Denominator Float64)), "
                "Main {stage}, "
                /// The compressed bytes the step wrote to temporary files; zero when it did not spill.
                "Spilled UInt64, "

                /// The sides of a join by their role: it builds from one side, such as a hash table, and
                /// probes it with the rows of the other. Each holds the stage of that role and what the
                /// join reported about the side.
                "Join Tuple("
                    "Build Tuple("
                        "{stage_fields}, SortTimeNs UInt64, SortShare Float64, "
                        "RowsEstimated Nullable(UInt64), Rows UInt64, QError Float64, "
                        "Matched UInt64, MatchRate Float64, Fanout Float64, "
                        "Size UInt64, Blocks UInt64, Storage LowCardinality(String), "
                        "Spilled UInt64, InputColumns String), "
                    "Probe Tuple("
                        "{stage_fields}, SortTimeNs UInt64, SortShare Float64, "
                        "RowsEstimated Nullable(UInt64), Rows UInt64, QError Float64, "
                        "Matched UInt64, MatchRate Float64, Fanout Float64, "
                        "Spilled UInt64, InputColumns String), "
                    "HashTable Tuple(UniqueKeys UInt64, Memory UInt64, Buckets UInt64, Rehashes UInt64), "
                    "Buffer Tuple(Memory UInt64, Compressed Bool), "
                    "Cost Tuple(Estimated Nullable(Float64), Actual UInt64), "
                    "Selectivity Tuple(EstimatedNDV Nullable(Float64), ActualCartesian Float64), "
                    "Output Tuple(Estimated Nullable(UInt64), Actual UInt64, QError Float64)), "

                "Aggregate Tuple("
                    "MemoryBytes UInt64, "
                    "PartialAggregation {stage}, "
                    "FinalAggregation {stage}), "

                "Sort Tuple("
                    "ScatterByPartition {stage}, "
                    "Sorting {stage}, "
                    "MergeSortedStreams {stage}, "
                    "FinishSort {stage}), "

                "RuntimeFilter Tuple("
                    "Type LowCardinality(String), "
                    "Reason String, "
                    "Replaced String, "
                    "UniqueKeys UInt64, "
                    "Size UInt64, "
                    "SetBits Float64, "
                    "Probe Tuple(RowsChecked UInt64, RowsPassed UInt64, PassRate Float64, RowsSkipped UInt64, RowsBeforeReady UInt64)), "

                "LazyFinal Tuple("
                    "ReadAndAggregate {stage}, "
                    "ReplacingMerge {stage})), "

            /// Only a `ReadFromMergeTree` has any.
            "Indexes Array(Tuple("
                "Type LowCardinality(String), "
                "Name String, "
                "Description String, "
                "Keys Array(String), "
                "Condition String, "
                "`Search Algorithm` String, "
                "`Initial Parts` UInt64, "
                "`Selected Parts` UInt64, "
                "`Initial Granules` UInt64, "
                "`Selected Granules` UInt64, "
                "Distributed Array(Tuple(`Parts send` UInt64, `Parts received` UInt64, `Granules send` UInt64, `Granules received` UInt64)))), "
            "Projections Array(Tuple("
                "Name String, "
                "Description String, "
                "Condition String, "
                "`Search Algorithm` String, "
                "`Selected Parts` UInt64, "
                "`Selected Marks` UInt64, "
                "`Selected Ranges` UInt64, "
                "`Selected Rows` UInt64, "
                "`Filtered Parts` UInt64)))))";

constexpr std::string_view stage_fields
    = "GroupId UInt64, WallClockTimeNs UInt64, Processors UInt64, "
      "ProcessorTimeNs Tuple(Min UInt64, Median UInt64, Max UInt64, Sum UInt64)";

DataTypePtr makeType()
{
    const String type_name = fmt::format(
        fmt::runtime(type_template),
        fmt::arg("stage", fmt::format("Tuple({})", stage_fields)),
        fmt::arg("stage_fields", stage_fields));
    return DataTypeFactory::instance().get(type_name);
}

/** A value of the column under construction, addressed by the names of its fields.
  *
  * A field that is never set keeps the default of its type, which is what makes a statistic that does
  * not apply to a step zero. The names are checked against the type only once the value is complete,
  * in `toField`. A name the type has no field for is a statistic added to the plan without a place in
  * the column: it throws, so that the server log names it rather than the plan silently losing it;
  * the row then has no plan, and the query itself does not fail (see `attachQueryPlan`).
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
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The field `{}` of the query plan column is set twice", path);
        target.value = std::move(field_value);
    }

    /// A new element of the array of tuples at `path`.
    PlanValue & append(std::string_view path)
    {
        auto & array = at(path);
        array.is_array = true;
        return array.elements.emplace_back();
    }

    [[nodiscard]] Field toField(const IDataType & type, std::string_view name) const
    {
        if (const auto * tuple_type = typeid_cast<const DataTypeTuple *>(&type))
            return tupleToField(*tuple_type, name);

        if (is_array)
        {
            const auto * array_type = typeid_cast<const DataTypeArray *>(&type);
            if (!array_type)
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The field `{}` of the query plan column is not an array", name);

            Array array;
            array.reserve(elements.size());
            for (const auto & element : elements)
                array.push_back(element.toField(*array_type->getNestedType(), name));
            return array;
        }

        if (!fields.empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The field `{}` of the query plan column is not a tuple", name);

        if (!value)
            return type.getDefault();

        /// A `UInt64` too large for a `Float64` to hold exactly is still the best a `Float64` can say.
        return convertFieldToTypeOrThrow(*value, type, /*from_type_hint=*/ nullptr, /*format_settings=*/ {}, /*convert_inexact_floats=*/ true);
    }

private:
    PlanValue & child(std::string_view name)
    {
        const auto it = std::ranges::find(fields, name, &std::pair<String, PlanValue>::first);
        if (it != fields.end())
            return it->second;
        return fields.emplace_back(String(name), PlanValue{}).second;
    }

    [[nodiscard]] Field tupleToField(const DataTypeTuple & type, std::string_view name) const
    {
        if (value || is_array)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The field `{}` of the query plan column is a tuple", name);

        for (const auto & [field_name, _] : fields)
            if (!type.tryGetPositionByName(field_name))
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "The query plan column has no field `{}` in `{}`", field_name, name.empty() ? "query_plan" : name);

        const auto & element_types = type.getElements();
        const auto & element_names = type.getElementNames();

        Tuple tuple;
        tuple.reserve(element_types.size());
        for (size_t i = 0; i < element_types.size(); ++i)
        {
            const auto it = std::ranges::find(fields, element_names[i], &std::pair<String, PlanValue>::first);
            if (it == fields.end())
                tuple.push_back(element_types[i]->getDefault());
            else
                tuple.push_back(it->second.toField(*element_types[i], name.empty() ? element_names[i] : fmt::format("{}.{}", name, element_names[i])));
        }
        return tuple;
    }

    std::optional<Field> value;
    /// A handful of fields per tuple, so a lookup is a scan.
    VectorWithMemoryTracking<std::pair<String, PlanValue>> fields;
    bool is_array = false;
    VectorWithMemoryTracking<PlanValue> elements;
};

String joinPath(std::string_view a, std::string_view b)
{
    if (a.empty())
        return String(b);
    if (b.empty())
        return String(a);
    return fmt::format("{}.{}", a, b);
}

/// Null for a metric the step did not collect, which then keeps the default of its field.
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

/// Builds the value of the column for one plan, keeping count of its text against the limit.
class PlanValueWriter
{
public:
    explicit PlanValueWriter(size_t max_text_size_)
        : max_text_size(max_text_size_)
    {
    }

    std::optional<Field> write(const CapturedPlan & captured)
    {
        PlanValue root;
        root.set(PlanJSONKeys::version, QueryPlanLogColumn::VERSION);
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
        root.set(PlanJSONKeys::output, strings(captured.output));

        /// Checked step by step, so that a plan far over the limit stops being copied soon after it
        /// crosses it rather than once all of it is.
        for (const auto & step : captured.nodes)
        {
            writeStep(root.append(PlanJSONKeys::nodes), step);
            if (max_text_size && text_size > max_text_size)
                return std::nullopt;
        }

        return root.toField(*QueryPlanLogColumn::getType(), "");
    }

private:
    Field string(const String & text)
    {
        text_size += text.size();
        return text;
    }

    template <typename Strings>
    Field strings(const Strings & texts)
    {
        Array array;
        array.reserve(texts.size());
        for (const auto & text : texts)
            array.push_back(string(text));
        return array;
    }

    void writeStep(PlanValue & node, const CapturedStep & step)
    {
        node.set(PlanJSONKeys::node_id, step.id);
        node.set(PlanJSONKeys::node_type, string(step.type));
        node.set(PlanJSONKeys::description, string(step.description));
        node.set(PlanJSONKeys::details, strings(step.details));

        Array children;
        children.reserve(step.children.size());
        for (const auto child : step.children)
            children.push_back(child);
        node.set(PlanJSONKeys::children, std::move(children));

        if (step.statistics)
            writeStatistics(node.at(PlanJSONKeys::statistics), *step.statistics);

        writeIndexes(node, step.indexes);
        writeProjections(node, step.projections);
    }

    void writeStatistics(PlanValue & statistics, const AnalyzedStepData & data)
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
                    writeTime(statistics, group);
                    break;
                case MetricGroupKey::Concurrency:
                    writeConcurrency(statistics, group);
                    break;
                case MetricGroupKey::Spill:
                    spilled += writeSpill(statistics, group, data.join_sides_swapped);
                    break;
                default:
                    spilled += writeGroup(statistics, group, data.join_sides_swapped);
                    break;
            }
        }

        if (spilled)
            statistics.set(placementOf(MetricGroupKey::Spill).field, spilled);

        for (const auto & stage : data.stage_reports)
            writeStage(statistics, stage);
    }

    /// Returns the bytes the group reports spilled from a side of a join.
    UInt64 writeGroup(PlanValue & statistics, const MetricGroup & group, bool join_sides_swapped)
    {
        const auto & placement = joinSidePlacement(group.key, join_sides_swapped);
        auto & target = statistics.at(joinPath(placement.kind, placement.field));

        UInt64 spilled = 0;
        for (const auto & metric : group.metrics)
        {
            auto value = metricToField(metric);
            if (!value)
                continue;

            if (placement.single_value)
            {
                if (metric.key != *placement.single_value || group.metrics.size() != 1)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "The metric group `{}` is stored as a single value, but has the metric `{}`",
                        toString(group.key), toString(metric.key));
                if (value->getType() == Field::Types::String)
                    text_size += value->safeGet<String>().size();
                target.set("", std::move(*value));
            }
            else
            {
                if (metric.key == MetricKey::Unnamed)
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "The metric group `{}` has an unnamed metric, which the query plan column has no field for",
                        toString(group.key));
                if (metric.key == MetricKey::Spilled)
                    spilled += spilledBytes(metric);
                if (value->getType() == Field::Types::String)
                    text_size += value->safeGet<String>().size();
                target.set(fieldName(metric.key), std::move(*value));
            }
        }
        return spilled;
    }

    /// For a join, the bytes it spilled from each side, as `Spilled` of `Join.Build` and `Join.Probe`.
    /// Returns the bytes the step spilled, which go to `Statistics.Spilled`.
    static UInt64 writeSpill(PlanValue & statistics, const MetricGroup & group, bool join_sides_swapped)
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
                        statistics.at(joinPath(placement.kind, placement.field)).set(fieldName(MetricKey::Spilled), std::move(*value));
                    break;
                }
                default:
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "The `Spill` group has the metric `{}`, which the query plan column has no field for", toString(metric.key));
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

    /// The group holds the time of the step and then that of its branch, under repeating metric keys.
    static void writeTime(PlanValue & statistics, const MetricGroup & group)
    {
        if (group.metrics.size() != 4)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unexpected layout of the `Time` group: {} metrics", group.metrics.size());

        constexpr std::array<std::string_view, 4> names{
            PlanJSONKeys::step_time_ns, PlanJSONKeys::step_time_share, PlanJSONKeys::branch_time_ns, PlanJSONKeys::branch_time_share};
        auto & time = statistics.at(placementOf(MetricGroupKey::Time).field);
        for (size_t i = 0; i < names.size(); ++i)
            if (auto value = metricToField(group.metrics[i]))
                time.set(names[i], std::move(*value));
    }

    /// The group holds the concurrency of the step and then that of its branch, each a fraction.
    static void writeConcurrency(PlanValue & statistics, const MetricGroup & group)
    {
        if (group.metrics.size() != 2)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unexpected layout of the `Concurrency` group: {} metrics", group.metrics.size());

        constexpr std::array<std::string_view, 2> names{PlanJSONKeys::step, PlanJSONKeys::branch};
        auto & concurrency = statistics.at(placementOf(MetricGroupKey::Concurrency).field);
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

    static void writeStage(PlanValue & statistics, const AnalyzedStage & stage)
    {
        const auto & placement = placementOfStage(stage.name);
        auto & target = statistics.at(joinPath(placement.kind, placement.field));

        target.set(PlanJSONKeys::group_id, stage.group_id);
        target.set(PlanJSONKeys::wall_clock_time_ns, stage.wall_clock_time_ns);
        target.set(PlanJSONKeys::processors, stage.total_num_processors);

        auto & processor_time = target.at(PlanJSONKeys::processor_time_ns);
        for (const auto & metric : stage.processor_distribution)
            if (auto value = metricToField(metric))
                processor_time.set(fieldName(metric.key), std::move(*value));

        /// What a join reported about one of its stages, such as the time a merge join spent sorting in it.
        for (const auto & metric : stage.inline_metrics)
            if (auto value = metricToField(metric))
                target.set(fieldName(metric.key), std::move(*value));
    }

    void writeIndexes(PlanValue & node, const PlanIndexStats & indexes)
    {
        for (size_t i = 0; i < indexes.size(); ++i)
        {
            const auto & stat = indexes[i];
            /// Nothing was applied.
            if (stat.type == PlanIndexType::None)
                continue;

            auto & index = node.append(PlanJSONKeys::indexes);
            index.set(PlanJSONKeys::type, string(toString(stat.type)));
            index.set(PlanJSONKeys::name, string(stat.name));
            index.set(PlanJSONKeys::description, string(stat.description));
            index.set(PlanJSONKeys::keys, strings(stat.used_keys));
            index.set(PlanJSONKeys::condition, string(stat.condition));
            index.set(PlanJSONKeys::search_algorithm, string(String(toString(stat.search_algorithm))));

            /// What an index started from is what the one before it left, so the first has none.
            if (i)
            {
                index.set(PlanJSONKeys::initial_parts, indexes[i - 1].num_parts_after);
                index.set(PlanJSONKeys::initial_granules, indexes[i - 1].num_granules_after);
            }
            index.set(PlanJSONKeys::selected_parts, stat.num_parts_after);
            index.set(PlanJSONKeys::selected_granules, stat.num_granules_after);

            /// What each replica contributed, but not which replica it was.
            for (const auto & replica : stat.distributed)
            {
                auto & distributed = index.append(PlanJSONKeys::distributed);
                distributed.set(PlanJSONKeys::parts_send, replica.num_parts_send);
                distributed.set(PlanJSONKeys::parts_received, replica.num_parts_received);
                distributed.set(PlanJSONKeys::granules_send, replica.num_granules_send);
                distributed.set(PlanJSONKeys::granules_received, replica.num_granules_received);
            }
        }
    }

    void writeProjections(PlanValue & node, const PlanProjectionStats & projections)
    {
        for (const auto & stat : projections)
        {
            auto & projection = node.append(PlanJSONKeys::projections);
            projection.set(PlanJSONKeys::name, string(stat.name));
            projection.set(PlanJSONKeys::description, string(stat.description));
            projection.set(PlanJSONKeys::condition, string(stat.condition));
            projection.set(PlanJSONKeys::search_algorithm, string(String(toString(stat.search_algorithm))));
            projection.set(PlanJSONKeys::selected_parts, stat.selected_parts);
            projection.set(PlanJSONKeys::selected_marks, stat.selected_marks);
            projection.set(PlanJSONKeys::selected_ranges, stat.selected_ranges);
            projection.set(PlanJSONKeys::selected_rows, stat.selected_rows);
            projection.set(PlanJSONKeys::filtered_parts, stat.filtered_parts);
        }
    }

    const size_t max_text_size;
    size_t text_size = 0;
};

}

DataTypePtr QueryPlanLogColumn::getType()
{
    static const DataTypePtr type = makeType();
    return type;
}

std::optional<Field> QueryPlanLogColumn::fromCapturedPlan(const CapturedPlan & captured, size_t max_text_size)
{
    return PlanValueWriter(max_text_size).write(captured);
}

}
