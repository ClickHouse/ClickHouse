#include <Columns/ColumnString.h>
#include <Common/FieldVisitorConvertToNumber.h>
#include <Common/FieldVisitorToString.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/checkStackSize.h>
#include <Common/formatReadable.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatSettings.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <base/EnumReflection.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <Processors/QueryPlan/Profiling/Capture/PlanIndexStats.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>
#include <Processors/QueryPlan/Profiling/Render/PlanJSONKeys.h>
#include <Processors/QueryPlan/Profiling/PlanStatisticsLayout.h>
#include <Processors/QueryPlan/Profiling/Render/FlatJSONPlanRenderer.h>

#include <algorithm>
#include <array>
#include <cmath>
#include <string_view>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

namespace
{

/// Printed in place of a parallelism or concurrency value when there was no work to measure it on,
/// as `EXPLAIN ANALYZE` does.
constexpr std::string_view unknown_value_text = "Unknown";

/// Whether a value is not worth showing: `NULL`, which is what a statistic that does not apply to a step,
/// or that the step did not report, and so is absent from the document, parses to, or the zero of its type.
bool isDefaultValue(const Field & field)
{
    switch (field.getType())
    {
        case Field::Types::Null:
            return true;
        case Field::Types::UInt64:
            return field.safeGet<UInt64>() == 0;
        case Field::Types::Int64:
            return field.safeGet<Int64>() == 0;
        case Field::Types::Float64:
        {
            /// A `NaN` ratio has nothing to show either.
            const Float64 value = field.safeGet<Float64>();
            return value == 0 || std::isnan(value);
        }
        case Field::Types::Bool:
            return !field.safeGet<bool>();
        case Field::Types::String:
            return field.safeGet<String>().empty();
        case Field::Types::Array:
            return field.safeGet<Array>().empty();
        case Field::Types::Tuple:
            return std::ranges::all_of(field.safeGet<Tuple>(), isDefaultValue);
        default:
            return false;
    }
}

/// A value of the plan with its type, so that the fields of a tuple can be found by name. Refers to
/// the value and the type of the argument, which outlive it.
class PlanView
{
public:
    PlanView(const Field & field_, const IDataType & type_)
        : field(&field_)
        , type(removeNullable(removeLowCardinality(type_.getPtr())).get())
    {
    }

    [[nodiscard]] const Field & value() const { return *field; }

    [[nodiscard]] bool isDefault() const { return isDefaultValue(*field); }

    /// The field at `path`, the names of the fields from this one down separated by dots.
    [[nodiscard]] PlanView at(std::string_view path) const
    {
        PlanView current = *this;
        while (!path.empty())
        {
            const size_t dot = path.find('.');
            current = current.child(path.substr(0, dot));
            path = dot == std::string_view::npos ? std::string_view{} : path.substr(dot + 1);
        }
        return current;
    }

    [[nodiscard]] bool isNull() const { return field->isNull(); }

    [[nodiscard]] size_t size() const { return tupleType().getElements().size(); }
    [[nodiscard]] std::string_view nameAt(size_t i) const { return tupleType().getElementNames()[i]; }

    /// A field of a `NULL` tuple is `NULL` too.
    [[nodiscard]] PlanView elementAt(size_t i) const
    {
        static const Field null;
        return PlanView(field->isNull() ? null : tuple()[i], *tupleType().getElements()[i]);
    }

    /// The elements of an array.
    [[nodiscard]] VectorWithMemoryTracking<PlanView> elements() const
    {
        const auto * array_type = typeid_cast<const DataTypeArray *>(type);
        if (!array_type || field->getType() != Field::Types::Array)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A field of the query plan is not an array: {}", field->dump());

        VectorWithMemoryTracking<PlanView> result;
        for (const auto & element : field->safeGet<Array>())
            result.emplace_back(element, *array_type->getNestedType());
        return result;
    }

    [[nodiscard]] double number() const
    {
        switch (field->getType())
        {
            case Field::Types::Null:
                return 0;
            case Field::Types::UInt64:
            case Field::Types::Int64:
            case Field::Types::Float64:
            case Field::Types::Bool:
                break;
            default:
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "A field of the query plan is not a number: {}", field->dump());
        }
        const double result = applyVisitor(FieldVisitorConvertToNumber<Float64>(), *field);
        if (!std::isfinite(result))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A field of the query plan is not a finite number: {}", field->dump());
        return result;
    }

    [[nodiscard]] UInt64 unsignedNumber() const
    {
        if (field->isNull())
            return 0;
        if (field->getType() != Field::Types::UInt64)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A field of the query plan is not a `UInt64`: {}", field->dump());
        return field->safeGet<UInt64>();
    }

    [[nodiscard]] String text() const
    {
        if (field->isNull())
            return {};
        if (const auto * enum_type = typeid_cast<const DataTypeEnum8 *>(type))
            return String(enum_type->getNameForValue(static_cast<Int8>(field->safeGet<Int64>())));

        switch (field->getType())
        {
            case Field::Types::Null:
                return {};
            case Field::Types::String:
                return field->safeGet<String>();
            case Field::Types::Bool:
                return field->safeGet<bool>() ? "yes" : "no";
            default:
                return applyVisitor(FieldVisitorToString(), *field);
        }
    }

private:
    const Field * field;
    const IDataType * type;

    [[nodiscard]] const DataTypeTuple & tupleType() const
    {
        const auto * tuple_type = typeid_cast<const DataTypeTuple *>(type);
        if (!tuple_type || (field->getType() != Field::Types::Tuple && !field->isNull()))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "A field of the query plan is not a tuple: {}", field->dump());
        return *tuple_type;
    }

    [[nodiscard]] const Tuple & tuple() const
    {
        static_cast<void>(tupleType());
        return field->safeGet<Tuple>();
    }

    [[nodiscard]] PlanView child(std::string_view name) const
    {
        const auto position = tupleType().tryGetPositionByName(name);
        if (!position)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The query plan has no field `{}`", name);
        return elementAt(*position);
    }
};

/// Mirrors `formatStepMetricValue` of `EXPLAIN ANALYZE`.
String formatMetricValue(MetricKey key, const PlanView & value)
{
    if (value.value().isNull())
        return String(missingValueText(key));

    /// A `Bool` column reads back as a number.
    if (key == MetricKey::Compressed)
        return value.number() != 0 ? "yes" : "no";

    switch (formatOf(key))
    {
        case MetricFormat::Bytes:
            return formatReadableSizeWithDecimalSuffix(value.number());
        case MetricFormat::Quantity:
            return formatReadableQuantity(value.number());
        case MetricFormat::Time:
            return formatReadableTime(value.number());
        case MetricFormat::Percent:
            return fmt::format("{:.2f}%", value.number());
        case MetricFormat::Ratio:
            return fmt::format("{:.2f}", value.number());
        case MetricFormat::Selectivity:
            return fmt::format("{:.4g}", value.number());
        case MetricFormat::Fraction:
        case MetricFormat::Raw:
            return value.text();
    }
    return value.text();
}

/// What a side of a join, `Build` or `Probe` of its row in `Joins`, holds that the join reported about
/// the side, rather than about the stage of that role.
bool isJoinSideField(std::string_view name)
{
    static constexpr std::array side_metrics{
        MetricKey::RowsEstimated, MetricKey::Rows, MetricKey::Matched, MetricKey::Fanout,
        MetricKey::Size, MetricKey::Blocks, MetricKey::Storage, MetricKey::Spilled};
    return std::ranges::any_of(side_metrics, [&](MetricKey key) { return fieldName(key) == name; });
}

/// Which fields of a tuple a line prints.
enum class FieldSet : uint8_t
{
    All,
    /// What a join reported about the stage of one of its sides, such as the time it spent sorting.
    StageReport,
    /// What a join reported about one of its sides.
    JoinSide,
};

/// The fields every stage has, which a side of a join starts with.
bool isStageField(std::string_view name)
{
    return name == PlanJSONKeys::group_id || name == PlanJSONKeys::wall_clock_time_ns || name == PlanJSONKeys::processors
        || name == PlanJSONKeys::processor_time_ns;
}

bool isInSet(std::string_view name, FieldSet set)
{
    /// Neither is a metric: the step that is the side, and the input columns, a line of their own.
    if (name == PlanJSONKeys::child || name == PlanJSONKeys::input_columns)
        return set == FieldSet::All;
    /// The stage of a side of a join is printed on the line of the stage.
    if (isStageField(name) && set != FieldSet::All)
        return false;
    switch (set)
    {
        case FieldSet::All: return true;
        case FieldSet::StageReport: return !isJoinSideField(name);
        case FieldSet::JoinSide: return isJoinSideField(name);
    }
}

/// The metrics of a group, as `name value` parts in the order of the fields. A field that holds its
/// default is left out, and so is one that `set` does not include.
VectorWithMemoryTracking<String> formatMetrics(const PlanView & group, FieldSet set)
{
    VectorWithMemoryTracking<String> parts;
    for (size_t i = 0; i < group.size(); ++i)
    {
        const auto name = group.nameAt(i);
        const auto element = group.elementAt(i);
        if (element.isDefault() || !isInSet(name, set))
            continue;
        /// A tuple of its own, such as the probe counters of a runtime filter, is a group of its own.
        if (element.value().getType() == Field::Types::Tuple)
            continue;

        if (const auto key = metricOfField(name))
        {
            const std::string_view display_name = toString(*key);
            String formatted = formatMetricValue(*key, element);
            parts.push_back(display_name.empty() ? std::move(formatted) : fmt::format("{} {}", display_name, formatted));
        }
        else
            parts.push_back(fmt::format("{} {}", name, element.text()));
    }
    return parts;
}

void writeJoined(WriteBuffer & out, const VectorWithMemoryTracking<String> & parts)
{
    bool first = true;
    for (const auto & part : parts)
    {
        if (!first)
            out << " · ";
        first = false;
        out << part;
    }
}

/// Whether the group is what a join reported about the stage of the same name, `Build` or `Probe`.
bool sharesStage(MetricGroupKey key)
{
    return key == MetricGroupKey::Build || key == MetricGroupKey::Probe;
}

/// The fields of its tuple that a group prints.
FieldSet fieldsOf(MetricGroupKey key)
{
    if (sharesStage(key))
        return FieldSet::StageReport;
    if (key == MetricGroupKey::Left || key == MetricGroupKey::Right)
        return FieldSet::JoinSide;
    return FieldSet::All;
}

/// The title of the line of a group. A join reports its sides by the children of its step, as `Left` and
/// `Right`, but the column holds them by their role, and so they are titled.
String groupTitle(MetricGroupKey key)
{
    switch (key)
    {
        case MetricGroupKey::Left: return "Probe side";
        case MetricGroupKey::Right: return "Build side";
        case MetricGroupKey::InputLeft: return "Input (probe)";
        case MetricGroupKey::InputRight: return "Input (build)";
        default: return String(toString(key));
    }
}

/// One step: its row in `Nodes`, `Joins` or `Aggregations`, and the array that is.
struct StepRow
{
    PlanView row;
    std::string_view array;
};

/// Renders one plan in the layout of `EXPLAIN ANALYZE`.
class PlanRenderer
{
public:
    PlanRenderer(const PlanView & plan_, WriteBuffer & out_)
        : plan(plan_)
        , out(out_)
    {
        execution_time_ns = plan.at(PlanJSONKeys::execution_time_ns).number();
        max_threads = plan.at(PlanJSONKeys::max_threads).unsignedNumber();
        collected_time = !plan.at(PlanJSONKeys::collected).at(PlanJSONKeys::collected_time).isDefault();

        for (const std::string_view array : {std::string_view(PlanJSONKeys::nodes), PlanStatisticsTarget::join, PlanStatisticsTarget::aggregation})
        {
            for (const auto & row : plan.at(array).elements())
            {
                const UInt64 id = row.at(PlanJSONKeys::node_id).unsignedNumber();
                if (!steps.emplace(id, StepRow{row, array}).second)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "The query plan has more than one step with id {}", id);
            }
        }

        for (const auto & row : plan.at(PlanJSONKeys::indexes).elements())
            indexes[row.at(PlanJSONKeys::node_id).unsignedNumber()].push_back(row);
        for (const auto & row : plan.at(PlanJSONKeys::projections).elements())
            projections[row.at(PlanJSONKeys::node_id).unsignedNumber()].push_back(row);
        for (const auto & row : plan.at(PlanStatisticsTarget::runtime_filter).elements())
            if (!runtime_filters.emplace(row.at(PlanJSONKeys::node_id).unsignedNumber(), row).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The query plan has more than one runtime filter of step {}", row.at(PlanJSONKeys::node_id).unsignedNumber());
    }

    void render()
    {
        renderNode(plan.at(PlanJSONKeys::root).unsignedNumber(), "", /*is_root=*/ true, /*is_last=*/ true);
    }

private:
    const PlanView & plan;
    WriteBuffer & out;

    double execution_time_ns = 0;
    UInt64 max_threads = 0;
    bool collected_time = false;

    UnorderedMapWithMemoryTracking<UInt64, StepRow> steps;
    UnorderedMapWithMemoryTracking<UInt64, VectorWithMemoryTracking<PlanView>> indexes;
    UnorderedMapWithMemoryTracking<UInt64, VectorWithMemoryTracking<PlanView>> projections;
    UnorderedMapWithMemoryTracking<UInt64, PlanView> runtime_filters;
    UnorderedSetWithMemoryTracking<UInt64> visited;

    /// What one step has, for rendering it.
    struct StepView
    {
        UInt64 id = 0;
        const StepRow & step;
        /// The element of its `Statistics`.
        PlanView common;
        /// Its stages that ran, by the name `IQueryPlanStep::getStepGroupName` gives them.
        VectorWithMemoryTracking<std::pair<std::string_view, PlanView>> stages;
    };

    [[nodiscard]] const StepRow & findStep(UInt64 id) const
    {
        auto it = steps.find(id);
        if (it == steps.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The query plan refers to step {}, which is in none of `Nodes`, `Joins` and `Aggregations`", id);
        return it->second;
    }

    /// `parent_prefix` is what every line of this node and its subtree starts with: one segment for
    /// each ancestor below the root, a bar where that ancestor has siblings still to come below it.
    void renderNode(UInt64 id, const String & parent_prefix, bool is_root, bool is_last)
    {
        checkStackSize();

        if (!visited.insert(id).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Node {} appears more than once in the query plan tree", id);

        const auto & step = findStep(id);
        const auto & row = step.row;

        VectorWithMemoryTracking<UInt64> children;
        for (const auto & child : row.at(PlanJSONKeys::children).elements())
            children.push_back(child.unsignedNumber());

        const char * continuation = is_last ? "   " : "│  ";
        String header_prefix = is_root ? parent_prefix : parent_prefix + (is_last ? "└──" : "├──");
        String detail_prefix = (is_root ? parent_prefix : parent_prefix + continuation) + (children.empty() ? "   " : "│  ");

        out << header_prefix << row.at(PlanJSONKeys::node_type).text() << "\n";

        renderJoin(step, detail_prefix);
        renderIndexes(id, detail_prefix);
        renderProjections(id, detail_prefix);

        /// None for a step of a query that threw, whose plan carries no statistics.
        if (const auto statistics = row.at(PlanJSONKeys::statistics); !statistics.isNull())
        {
            StepView view{.id = id, .step = step, .common = statistics, .stages = stagesOf(step)};
            renderStatistics(view, detail_prefix);
        }

        const String children_prefix = is_root ? parent_prefix : parent_prefix + continuation;
        for (size_t i = 0; i < children.size(); ++i)
            renderNode(children[i], children_prefix, /*is_root=*/ false, /*is_last=*/ i + 1 == children.size());
    }

    /// The stages of a step that ran, by the name `IQueryPlanStep::getStepGroupName` gives them. A join
    /// and an aggregation have them as named fields, which are `NULL`, or have no processors, for a stage
    /// that did not run.
    static VectorWithMemoryTracking<std::pair<std::string_view, PlanView>> stagesOf(const StepRow & step)
    {
        VectorWithMemoryTracking<std::pair<std::string_view, PlanView>> result;
        if (step.array == PlanStatisticsTarget::join)
        {
            for (const auto & placement : stagePlacements())
            {
                if (placement.value != PlanJSONKeys::main_stage && joinSideOfStage(placement.name).empty())
                    continue;
                appendIfRan(result, placement.name, step.row.at(placement.value));
            }
        }
        else if (step.array == PlanStatisticsTarget::aggregation)
        {
            for (const auto & placement : stagePlacements())
            {
                if (const auto field = aggregationFieldOfStage(placement.name); !field.empty())
                    appendIfRan(result, placement.name, step.row.at(field));
            }
        }
        else
        {
            for (const auto & stage : step.row.at(PlanJSONKeys::stages).elements())
                result.emplace_back(stageName(stage), stage);
        }
        return result;
    }

    static void appendIfRan(VectorWithMemoryTracking<std::pair<std::string_view, PlanView>> & stages, std::string_view name, const PlanView & stage)
    {
        if (stage.at(PlanJSONKeys::processors).unsignedNumber() != 0)
            stages.emplace_back(name, stage);
    }

    /// The name a step gives a stage, from its value of `StageName`.
    static std::string_view stageName(const PlanView & stage)
    {
        const String value = stage.at(PlanJSONKeys::name).text();
        const auto placements = stagePlacements();
        const auto it = std::ranges::find(placements, value, &StagePlacement::value);
        if (it == placements.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The query plan has a stage `{}`, which this server does not know", value);
        return it->name;
    }

    /// The tuple that holds a group. Empty when the step has none, such as a step that is not a join
    /// for a group of a join, or a step that built no runtime filter.
    [[nodiscard]] std::optional<PlanView> placed(const StepView & view, const GroupPlacement & placement) const
    {
        std::optional<PlanView> target;
        if (placement.target == PlanStatisticsTarget::common)
            target = view.common;
        else if (placement.target == PlanStatisticsTarget::runtime_filter)
        {
            if (const auto it = runtime_filters.find(view.id); it != runtime_filters.end())
                target = it->second;
        }
        else if (placement.target == view.step.array)
            target = view.step.row;

        if (!target || placement.field.empty())
            return target;
        return target->at(placement.field);
    }

    static bool hasStage(const StepView & view, std::string_view name)
    {
        return std::ranges::any_of(view.stages, [&](const auto & stage) { return stage.first == name; });
    }

    /// The groups other than `IO`, `Time` and `Concurrency` that the step reported, in the order
    /// `EXPLAIN ANALYZE` prints them: those with a value other than the default.
    [[nodiscard]] VectorWithMemoryTracking<std::pair<MetricGroupKey, PlanView>> reportedGroups(const StepView & view) const
    {
        VectorWithMemoryTracking<std::pair<MetricGroupKey, PlanView>> result;
        for (const auto & placement : groupPlacements())
        {
            if (placement.group == MetricGroupKey::IO || placement.group == MetricGroupKey::Time
                || placement.group == MetricGroupKey::Concurrency)
                continue;

            const auto group = placed(view, placement);
            if (!group)
                continue;

            /// The row of the filter is there only when the step built one.
            if (placement.group == MetricGroupKey::RuntimeFilter)
            {
                result.emplace_back(placement.group, *group);
                continue;
            }

            /// The bytes the step spilled, zero when it did not.
            if (placement.group == MetricGroupKey::Spill)
            {
                if (!group->isDefault())
                    result.emplace_back(placement.group, *group);
                continue;
            }

            /// A group of its own only when the stage it belongs to did not run; otherwise it is
            /// printed on the line of the stage.
            if (sharesStage(placement.group) && hasStage(view, joinSideStage(placement.group)))
                continue;

            if (placement.single_value ? !group->isDefault() : !formatMetrics(*group, fieldsOf(placement.group)).empty())
                result.emplace_back(placement.group, *group);
        }
        return result;
    }

    /// The name of the stage of a side of a join.
    static std::string_view joinSideStage(MetricGroupKey key)
    {
        return key == MetricGroupKey::Build ? "build" : "probe";
    }

    /// The kind, strictness and algorithm of a join, as `EXPLAIN` describes a join step.
    void renderJoin(const StepRow & step, const String & prefix)
    {
        if (step.array != PlanStatisticsTarget::join)
            return;

        const std::array<std::pair<const char *, const char *>, 3> fields = {{
            {"Type", PlanJSONKeys::join_kind},
            {"Strictness", PlanJSONKeys::join_strictness},
            {"Algorithm", PlanJSONKeys::join_algorithm},
        }};
        for (const auto & [title, key] : fields)
        {
            if (String value = step.row.at(key).text(); !value.empty())
                out << prefix << title << ": " << value << "\n";
        }
    }

    /// Mirrors `ReadFromMergeTree::describeIndexes`, without what the plan does not hold: the
    /// description, keys and condition of an index, its search algorithm, the number of selected
    /// ranges and what each replica analysed.
    void renderIndexes(UInt64 id, const String & prefix)
    {
        const auto it = indexes.find(id);
        if (it == indexes.end())
            return;

        const String indent = "  ";
        out << prefix << "Indexes:\n";

        for (size_t i = 0; i < it->second.size(); ++i)
        {
            const auto & index = it->second[i];
            const String type = index.at(PlanJSONKeys::type).text();
            const auto type_value = magic_enum::enum_cast<PlanIndexType>(type);
            out << prefix << indent << (type_value ? toString(*type_value) : type.c_str()) << "\n";

            if (String name = index.at(PlanJSONKeys::name).text(); !name.empty())
                out << prefix << indent << indent << "Name: " << name << "\n";

            /// What an index started from is what the one before it left, so the first has none.
            const auto print_selected = [&](std::string_view title, const char * selected_key, const char * initial_key)
            {
                out << prefix << indent << indent << title << ": " << index.at(selected_key).text();
                if (i)
                    out << "/" << index.at(initial_key).text();
                out << "\n";
            };
            print_selected("Parts", PlanJSONKeys::index_selected_parts, PlanJSONKeys::index_initial_parts);
            print_selected("Granules", PlanJSONKeys::index_selected_granules, PlanJSONKeys::index_initial_granules);
        }
    }

    /// Mirrors `ReadFromMergeTree::describeProjections`, which `EXPLAIN ANALYZE` prints with
    /// `projections = 1`, without the description, condition and search algorithm, which the plan
    /// does not hold. The plan always holds the projections, so they are always printed.
    void renderProjections(UInt64 id, const String & prefix)
    {
        const auto it = projections.find(id);
        if (it == projections.end())
            return;

        const String indent = "  ";
        out << prefix << "Projections:\n";

        for (const auto & projection : it->second)
        {
            out << prefix << indent << "Name: " << projection.at(PlanJSONKeys::name).text() << "\n";

            const std::array<std::pair<const char *, const char *>, 5> counts = {{
                {"Parts", PlanJSONKeys::index_selected_parts},
                {"Marks", PlanJSONKeys::projection_selected_marks},
                {"Ranges", PlanJSONKeys::projection_selected_ranges},
                {"Rows", PlanJSONKeys::projection_selected_rows},
                {"Filtered Parts", PlanJSONKeys::projection_filtered_parts},
            }};
            for (const auto & [title, key] : counts)
                out << prefix << indent << indent << title << ": " << projection.at(key).text() << "\n";
        }
    }

    void renderStatistics(const StepView & view, const String & prefix)
    {
        for (const auto & [key, group] : reportedGroups(view))
        {
            const auto & placement = placementOf(key);
            if (key == MetricGroupKey::RuntimeFilter)
                renderRuntimeFilter(group, prefix);
            else if (key == MetricGroupKey::Spill)
                renderSpill(group, prefix);
            else if (placement.single_value)
            {
                const std::string_view name = toString(*placement.single_value);
                const String value = formatMetricValue(*placement.single_value, group);
                out << prefix << groupTitle(key) << ": " << (name.empty() ? value : fmt::format("{} {}", name, value)) << "\n";
            }
            else
            {
                out << prefix << groupTitle(key) << ": ";
                writeJoined(out, formatMetrics(group, fieldsOf(key)));
                out << "\n";
            }
        }

        renderIO(view.common.at(placementOf(MetricGroupKey::IO).field), prefix);
        if (collected_time)
        {
            renderTime(view.common.at(placementOf(MetricGroupKey::Time).field), prefix);
            renderConcurrency(view.common.at(placementOf(MetricGroupKey::Concurrency).field), prefix);
        }

        renderStages(view, prefix);
    }

    /// The bytes the step spilled. A join also tells how much from each side on the line of that side.
    void renderSpill(const PlanView & spilled, const String & prefix)
    {
        out << prefix << toString(MetricGroupKey::Spill) << ": " << toString(MetricKey::Spilled) << " "
            << formatMetricValue(MetricKey::Spilled, spilled) << "\n";
    }

    /// Mirrors `printRuntimeFilterGroup`: the type, then the reason if the filter is disabled, then the
    /// optional details, e.g. `Runtime filter (disabled: bloom filter saturated, size 524.29 KB, set bits 0.07%)`.
    void renderRuntimeFilter(const PlanView & group, const String & prefix)
    {
        const auto reported = [&](MetricKey key) { return runtimeFilterValueFromColumn(key, group.at(fieldName(key)).text()); };

        out << prefix << toString(MetricGroupKey::RuntimeFilter) << " (" << reported(MetricKey::FilterType);
        if (String reason = reported(MetricKey::Reason); !reason.empty())
            out << ": " << reason;
        if (String replaced = reported(MetricKey::ReplacedFilterType); !replaced.empty())
            out << ", replaced " << replaced;
        /// Not rounded, to compare it with `join_runtime_filter_exact_values_limit`.
        if (const UInt64 unique_keys = group.at(fieldName(MetricKey::UniqueKeys)).unsignedNumber())
            out << ", " << unique_keys << " " << toString(MetricKey::UniqueKeys);

        for (size_t i = 0; i < group.size(); ++i)
        {
            const auto name = group.nameAt(i);
            const auto key = metricOfField(name);
            if (name == PlanJSONKeys::node_id || key == MetricKey::FilterType || key == MetricKey::Reason
                || key == MetricKey::ReplacedFilterType || key == MetricKey::UniqueKeys)
                continue;
            const auto element = group.elementAt(i);
            if (element.isDefault() || element.value().getType() == Field::Types::Tuple)
                continue;
            if (key)
                out << ", " << toString(*key) << " " << formatMetricValue(*key, element);
            else
                out << ", " << name << " " << element.text();
        }
        out << ")\n";
    }

    /// Mirrors `printIOGroup`.
    void renderIO(const PlanView & io, const String & prefix)
    {
        const double input_rows = io.at(fieldName(MetricKey::InputRows)).number();
        const double output_rows = io.at(fieldName(MetricKey::OutputRows)).number();
        const double input_bytes = io.at(fieldName(MetricKey::InputBytes)).number();
        const double output_bytes = io.at(fieldName(MetricKey::OutputBytes)).number();

        const auto precision = [](double value) -> UInt8 { return value < 1000 ? 0 : 2; };

        out << prefix << "I/O: rows "
            << formatReadableQuantity(input_rows, precision(input_rows)) << " → "
            << formatReadableQuantity(output_rows, precision(output_rows));

        if (input_rows != output_rows && input_rows != 0)
            out << fmt::format(" ({:.2f}%)", 100.0 * output_rows / input_rows);

        if (input_bytes != 0 || output_bytes != 0)
            out << " · " << formatReadableSizeWithDecimalSuffix(input_bytes, precision(input_bytes))
                << " → " << formatReadableSizeWithDecimalSuffix(output_bytes, precision(output_bytes));

        out << "\n";
    }

    /// Mirrors `printTimeGroup`, computing the shares of the query's time as `analyzeTime` does.
    void renderTime(const PlanView & time, const String & prefix)
    {
        const auto print_part = [&](std::string_view name, const char * time_key)
        {
            const double time_ns = time.at(time_key).number();
            const double share = execution_time_ns != 0 ? 100.0 * time_ns / execution_time_ns : 0;
            out << name << " " << formatReadableTime(time_ns) << " (" << fmt::format("{:.2f}%", share) << ")";
        };

        out << prefix << "Time: ";
        print_part("step", PlanJSONKeys::step_time_ns);
        out << " · ";
        print_part("branch", PlanJSONKeys::branch_time_ns);
        out << "\n";
    }

    /// Mirrors `printConcurrencyGroup`. A part that did no work has no concurrency, stored as `0/0`.
    void renderConcurrency(const PlanView & concurrency, const String & prefix)
    {
        const auto format_part = [&](const char * key) -> String
        {
            const auto part = concurrency.at(key);
            const double denominator = part.at(PlanJSONKeys::denominator).number();
            if (denominator == 0)
                return String(unknown_value_text);
            return fmt::format("{:.2f}/{:.0f}", part.at(PlanJSONKeys::numerator).number(), denominator);
        };

        out << prefix << "Concurrency: step " << format_part(PlanJSONKeys::step) << " · branch " << format_part(PlanJSONKeys::branch) << "\n";
    }

    /// Mirrors `printStage`, recomputing the share of the query's time and the parallelism of the
    /// stage the way `buildAnalyzedStages` does, from the values the plan keeps.
    void renderStages(const StepView & view, const String & prefix)
    {
        const auto & stages = view.stages;
        const bool label_stages = stages.size() > 1 || (stages.size() == 1 && !stages.front().first.empty());

        for (const auto & [name, stage] : stages)
        {
            out << prefix << "  ";
            if (label_stages)
            {
                out << "Stage";
                if (!name.empty())
                    out << " (" << name << ")";
                out << ": ";
            }

            const double wall_clock_time_ns = stage.at(PlanJSONKeys::wall_clock_time_ns).number();
            out << "time " << formatReadableTime(wall_clock_time_ns);

            if (execution_time_ns != 0)
                out << fmt::format(" ({:.2f}%)", 100.0 * wall_clock_time_ns / execution_time_ns);

            out << " · parallelism ";
            if (wall_clock_time_ns != 0)
            {
                const double sum_elapsed_ns = stage.at(PlanJSONKeys::processor_time_ns).at(fieldName(MetricKey::Sum)).number();
                const UInt64 processors = stage.at(PlanJSONKeys::processors).unsignedNumber();
                const UInt64 max_parallelism = max_threads ? std::min(max_threads, processors) : processors;
                out << fmt::format("{:.2f}/{}", sum_elapsed_ns / wall_clock_time_ns, max_parallelism);
            }
            else
                out << unknown_value_text;

            /// What the join reported about the stage of a side, such as the time it spent sorting in it.
            if (const auto side = joinSideOfStage(name); !side.empty() && view.step.array == PlanStatisticsTarget::join)
                for (const auto & part : formatMetrics(view.step.row.at(side), FieldSet::StageReport))
                    out << " · " << part;

            out << "\n";
        }
    }
};

/** planToString(query_plan) - renders the `query_plan` column of `system.query_log` as the text tree
  * that `EXPLAIN ANALYZE` prints. Best effort: it shows what the plan holds, so the query summary
  * header, which needs values that are not in the plan, is not printed.
  */
class FunctionPlanToString final : public IFunction
{
public:
    static constexpr auto name = "planToString";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionPlanToString>(); }

    [[nodiscard]] String getName() const override { return name; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 1; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }
    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }

    /// The default implementation would apply the function to the default value of the argument,
    /// which renders to an empty string anyway.
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return false; }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        FunctionArgumentDescriptors mandatory_args{
            {"query_plan",
             static_cast<FunctionArgumentDescriptor::TypeValidator>([](const IDataType & type) { return isString(type) || isObject(type); }),
             nullptr,
             "JSON or String"},
        };
        validateFunctionArguments(*this, arguments, mandatory_args);

        return make_intrusive<DataTypeString>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const auto & argument = arguments[0];
        const auto * documents = checkAndGetColumn<ColumnString>(argument.column.get());
        const auto argument_serialization = argument.type->getDefaultSerialization();

        auto result = ColumnString::create();
        result->reserve(input_rows_count);

        String document;
        for (size_t row = 0; row < input_rows_count; ++row)
        {
            if (documents)
            {
                document = documents->getDataAt(row);
            }
            else
            {
                WriteBufferFromString document_out(document);
                argument_serialization->serializeText(*argument.column, row, document_out, getFormatSettings());
                document_out.finalize();
            }

            const String rendered = render(document);
            result->insertData(rendered.data(), rendered.size());
        }

        return result;
    }

private:
    /// A document is parsed into a named tuple, a field of which the document lacks taking its
    /// default, which is `NULL` for a field that a step can lack.
    static const FormatSettings & getFormatSettings()
    {
        static const FormatSettings settings = []
        {
            FormatSettings result;
            result.json.read_named_tuples_as_objects = true;
            result.json.defaults_for_missing_elements_in_named_tuple = true;
            result.json.ignore_unknown_keys_in_named_tuple = true;
            return result;
        }();
        return settings;
    }

    /// The document parsed into a value of `type`.
    static Field parse(const String & document, const IDataType & type)
    {
        auto column = type.createColumn();
        ReadBufferFromString in(document);
        type.getDefaultSerialization()->deserializeTextJSON(*column, in, getFormatSettings());
        skipWhitespaceIfAny(in);
        if (!in.eof())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The query plan has text after its JSON document");
        return (*column)[0];
    }

    static String render(const String & document)
    {
        /// An empty `String`, rather than an empty document.
        if (document.empty())
            return {};

        /// Only the version is read first: a document of another version may not fit the layout of this one.
        static const DataTypePtr version_type = make_intrusive<DataTypeTuple>(
            DataTypes{make_intrusive<DataTypeUInt64>()}, Strings{PlanJSONKeys::version});
        const UInt64 version = parse(document, *version_type).safeGet<Tuple>()[0].safeGet<UInt64>();

        WriteBufferFromOwnString out;
        if (version == 0)
        {
            /// A `QueryStart` row, one of a query run without `log_query_plans`, or one whose plan
            /// could not be logged has no plan.
            return {};
        }
        else if (version != FlatJSONPlanRenderer::VERSION)
        {
            /// A query over the logs of several servers can meet a newer version during a rolling upgrade.
            /// One such row must not fail the whole query, so a version this server does not read renders
            /// as an error of its own row. For the same reason, a later version of this function has to
            /// keep reading every version written before.
            out << "Error: unsupported query plan version " << version << ", this server reads version " << FlatJSONPlanRenderer::VERSION << "\n";
        }
        else
        {
            const auto & layout = *FlatJSONPlanRenderer::getLayout();
            const Field plan = parse(document, layout);
            const PlanView view(plan, layout);
            PlanRenderer(view, out).render();
        }

        /// Every line ends with a newline; the last one is dropped, as in the output of `EXPLAIN`, so
        /// that a row-per-line format does not add an empty line after the tree.
        String rendered = out.str();
        if (rendered.ends_with('\n'))
            rendered.pop_back();
        return rendered;
    }
};

}

REGISTER_FUNCTION(PlanToString)
{
    FunctionDocumentation::Description description = R"(
Renders a query plan, as written to the `query_plan` column of [`system.query_log`](/reference/system-tables/query_log) when the [`log_query_plans`](/reference/settings/session-settings/log-query#log_query_plans) setting is enabled, as the text tree that `EXPLAIN ANALYZE` prints.

The rendering is best effort: it shows the steps, their indexes, projections and per-step statistics that the plan holds, and the type, strictness and algorithm of each join. The plan does not hold the text a step describes itself with, so the descriptions and details of the steps, the conditions and search algorithms of indexes and the output columns are not shown. Nor does it hold values that can be computed from others: the shares of the query's time are computed and shown, while the match rates, q-errors and sort shares of joins and the pass rates of runtime filters are not shown. Projections are always shown, as `EXPLAIN ANALYZE projections = 1` does. The query summary that `EXPLAIN ANALYZE` prints above the tree is not shown, because the planning time, the rows and bytes read and the peak memory usage are not part of the plan. They are in other columns of `system.query_log`.

A statistic that does not apply to a step, or was not collected, is absent from the document and is not shown. Nor is a statistic that is zero, except for the rows and bytes of `I/O`. The time and the concurrency of the steps are shown when the query collected them.

A row without a plan, such as a `QueryStart` row or one whose plan could not be logged, holds an empty document and renders as an empty string. A plan of a version that this server does not read renders as `Error: ` followed by the reason, so that one such row does not fail a query over many rows.
    )";
    FunctionDocumentation::Syntax syntax = "planToString(query_plan)";
    FunctionDocumentation::Arguments arguments = {
        {"query_plan", "The query plan, as stored in the `query_plan` column of `system.query_log`, or the same JSON document as a string.", {"JSON", "String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"The query plan as a text tree.", {"String"}};
    FunctionDocumentation::Examples examples = {
        {
            "Render the plan of the last query that logged one",
            R"(
SELECT count() FROM numbers(1000) WHERE number % 3 = 0 SETTINGS log_query_plans = 1 FORMAT Null;
SYSTEM FLUSH LOGS query_log;

SELECT planToString(query_plan)
FROM system.query_log
WHERE type = 'QueryFinish' AND query_plan.Version IS NOT NULL
ORDER BY event_time_microseconds DESC
LIMIT 1
FORMAT TSVRaw
            )",
            R"DOCS_MD(
Expression
│  I/O: rows 1 → 1 · 8 B → 8 B
│    time 1.58 us (0.81%) · parallelism 0.97/1
└──Aggregating
   │  Memory: bytes 4.10 KB
   │  I/O: rows 334 → 1 (0.30%) · 0 B → 8 B
   │    Stage (partial aggregation): time 56.13 us (28.94%) · parallelism 1.00/1
   │    Stage (final aggregation): time 5.12 us (2.64%) · parallelism 0.98/1
   └──Expression
      │  I/O: rows 334 → 334
      │    time 1.75 us (0.90%) · parallelism 0.89/1
      └──Filter
         │  I/O: rows 1.00 thousand → 334 (33.40%) · 8.00 KB → 0 B
         │    time 15.97 us (8.24%) · parallelism 1.00/1
         └──ReadFromSystemNumbers
               I/O: rows 0 → 1.00 thousand · 0 B → 8.00 KB
                 time 9.06 us (4.67%) · parallelism 0.96/1
            )DOCS_MD"
        }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionPlanToString>(documentation);
}

}
