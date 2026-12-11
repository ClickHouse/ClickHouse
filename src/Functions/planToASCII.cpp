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
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/IFunction.h>
#include <IO/Operators.h>
#include <IO/WriteBufferFromString.h>
#include <Processors/QueryPlan/Profiling/Metrics/StepAnalyzeInfo.h>
#include <Processors/QueryPlan/Profiling/Render/PlanJSONKeys.h>
#include <Processors/QueryPlan/Profiling/PlanStatisticsLayout.h>
#include <Processors/QueryPlan/Profiling/QueryPlanLogColumn.h>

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

/// Whether a value is the default of its field, which is what a statistic that does not apply to a
/// step, or that the step did not report, is stored as.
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
            return field.safeGet<Float64>() == 0;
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

    [[nodiscard]] size_t size() const { return tuple().size(); }
    [[nodiscard]] std::string_view nameAt(size_t i) const { return tupleType().getElementNames()[i]; }
    [[nodiscard]] PlanView elementAt(size_t i) const { return PlanView(tuple()[i], *tupleType().getElements()[i]); }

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
        if (!tuple_type || field->getType() != Field::Types::Tuple)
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

/// The fields every stage has. What follows them in a stage is what the step reported about it.
bool isStageField(std::string_view name)
{
    return name == PlanJSONKeys::group_id || name == PlanJSONKeys::wall_clock_time_ns || name == PlanJSONKeys::processors
        || name == PlanJSONKeys::processor_time_ns;
}

/// What a side of a join, `Join.Build` or `Join.Probe`, holds besides its stage: what the join reported
/// about the side.
bool isJoinSideField(std::string_view name)
{
    static constexpr std::array side_metrics{
        MetricKey::RowsEstimated, MetricKey::Rows, MetricKey::QError, MetricKey::Matched, MetricKey::MatchRate,
        MetricKey::Fanout, MetricKey::Size, MetricKey::Blocks, MetricKey::Storage, MetricKey::Spilled};
    return name == PlanJSONKeys::input_columns
        || std::ranges::any_of(side_metrics, [&](MetricKey key) { return fieldName(key) == name; });
}

/// Which fields of a tuple a line prints.
enum class FieldSet : uint8_t
{
    All,
    /// What a step reported about one of its stages: neither the fields of the stage nor, in a side of a
    /// join, what it reported about the side.
    StageReport,
    /// What a join reported about one of its sides. Its input columns are a line of their own.
    JoinSide,
};

/// The metrics of a group, as `name value` parts in the order of the fields. A field that holds its
/// default is left out, and so is one that `set` does not include.
VectorWithMemoryTracking<String> formatMetrics(const PlanView & group, FieldSet set)
{
    VectorWithMemoryTracking<String> parts;
    for (size_t i = 0; i < group.size(); ++i)
    {
        const auto name = group.nameAt(i);
        const auto element = group.elementAt(i);
        if (element.isDefault())
            continue;
        if (set == FieldSet::StageReport && (isStageField(name) || isJoinSideField(name)))
            continue;
        if (set == FieldSet::JoinSide && (!isJoinSideField(name) || name == PlanJSONKeys::input_columns))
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

/// Whether the group shares its tuple with the stage of the same name: the metrics a join reports
/// about its `Build` and `Probe`.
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

        nodes = plan.at(PlanJSONKeys::nodes).elements();
        for (size_t i = 0; i < nodes.size(); ++i)
        {
            const UInt64 id = nodes[i].at(PlanJSONKeys::node_id).unsignedNumber();
            if (!nodes_by_id.emplace(id, i).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "The query plan has more than one node with id {}", id);
        }
    }

    void render()
    {
        const auto output = plan.at(PlanJSONKeys::output).elements();
        if (!output.empty())
        {
            out << "Output: ";
            for (size_t i = 0; i < output.size(); ++i)
            {
                if (i)
                    out << ", ";
                out << output[i].text();
            }
            out << "\n\n";
        }

        renderNode(plan.at(PlanJSONKeys::root).unsignedNumber(), "", /*is_root=*/ true, /*is_last=*/ true);
    }

private:
    const PlanView & plan;
    WriteBuffer & out;

    double execution_time_ns = 0;
    UInt64 max_threads = 0;
    bool collected_time = false;

    VectorWithMemoryTracking<PlanView> nodes;
    UnorderedMapWithMemoryTracking<UInt64, size_t> nodes_by_id;
    UnorderedSetWithMemoryTracking<UInt64> visited;

    [[nodiscard]] const PlanView & findNode(UInt64 id) const
    {
        auto it = nodes_by_id.find(id);
        if (it == nodes_by_id.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The query plan refers to node {}, which is not in `Nodes`", id);
        return nodes[it->second];
    }

    /// `parent_prefix` is what every line of this node and its subtree starts with: one segment for
    /// each ancestor below the root, a bar where that ancestor has siblings still to come below it.
    void renderNode(UInt64 id, const String & parent_prefix, bool is_root, bool is_last)
    {
        checkStackSize();

        if (!visited.insert(id).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Node {} appears more than once in the query plan tree", id);

        const auto & node = findNode(id);

        VectorWithMemoryTracking<UInt64> children;
        for (const auto & child : node.at(PlanJSONKeys::children).elements())
            children.push_back(child.unsignedNumber());

        const char * continuation = is_last ? "   " : "│  ";
        String header_prefix = is_root ? parent_prefix : parent_prefix + (is_last ? "└──" : "├──");
        String detail_prefix = (is_root ? parent_prefix : parent_prefix + continuation) + (children.empty() ? "   " : "│  ");

        out << header_prefix << node.at(PlanJSONKeys::node_type).text();
        if (String description = node.at(PlanJSONKeys::description).text(); !description.empty())
            out << " (" << description << ")";
        out << "\n";

        /// All defaults for a step of a query that threw, whose plan carries no statistics.
        const auto statistics = node.at(PlanJSONKeys::statistics);
        const bool has_statistics = !statistics.isDefault();

        VectorWithMemoryTracking<MetricGroupKey> groups;
        if (has_statistics)
            groups = reportedGroups(statistics);

        renderDetails(node, groups, detail_prefix);
        renderIndexes(node, detail_prefix);
        renderProjections(node, detail_prefix);
        if (has_statistics)
            renderStatistics(statistics, groups, detail_prefix);

        const String children_prefix = is_root ? parent_prefix : parent_prefix + continuation;
        for (size_t i = 0; i < children.size(); ++i)
            renderNode(children[i], children_prefix, /*is_root=*/ false, /*is_last=*/ i + 1 == children.size());
    }

    /// The tuple that holds a group, or a stage.
    static PlanView placed(const PlanView & statistics, std::string_view kind, std::string_view field)
    {
        const auto target = kind.empty() ? statistics : statistics.at(kind);
        return field.empty() ? target : target.at(field);
    }

    /// Every stage that ran has a processor.
    static bool stageRan(const PlanView & stage) { return stage.at(PlanJSONKeys::processors).unsignedNumber() != 0; }

    /// The groups other than `IO`, `Time` and `Concurrency` that the step reported, in the order
    /// `EXPLAIN ANALYZE` prints them: those with a value other than the default.
    static VectorWithMemoryTracking<MetricGroupKey> reportedGroups(const PlanView & statistics)
    {
        VectorWithMemoryTracking<MetricGroupKey> result;
        for (const auto & placement : groupPlacements())
        {
            if (placement.group == MetricGroupKey::IO || placement.group == MetricGroupKey::Time
                || placement.group == MetricGroupKey::Concurrency)
                continue;

            const auto group = placed(statistics, placement.kind, placement.field);
            if (placement.group == MetricGroupKey::Spill)
            {
                if (!group.isDefault())
                    result.push_back(placement.group);
                continue;
            }
            if (placement.group == MetricGroupKey::RuntimeFilter)
            {
                if (!group.at(fieldName(MetricKey::FilterType)).isDefault())
                    result.push_back(placement.group);
                continue;
            }

            /// A group of its own only when the stage it belongs to did not run; otherwise it is
            /// printed on the line of the stage.
            if (sharesStage(placement.group) && stageRan(group))
                continue;

            if (placement.single_value ? !group.isDefault() : !formatMetrics(group, fieldsOf(placement.group)).empty())
                result.push_back(placement.group);
        }
        return result;
    }

    /// A join writes its estimates among its details, as `Cost: estimated ...`, and its statistics
    /// again under the same group. `EXPLAIN ANALYZE` prints the group in place of the detail, so a
    /// detail line that a printed group replaces is left out.
    void renderDetails(const PlanView & node, const VectorWithMemoryTracking<MetricGroupKey> & groups, const String & prefix)
    {
        VectorWithMemoryTracking<String> replaced_prefixes;
        for (const auto group : groups)
            replaced_prefixes.push_back(fmt::format("{}: ", toString(group)));

        for (const auto & detail : node.at(PlanJSONKeys::details).elements())
        {
            const String line = detail.text();
            const bool replaced = std::ranges::any_of(replaced_prefixes, [&](const String & p) { return line.starts_with(p); });
            if (!replaced)
                out << prefix << line << "\n";
        }
    }

    /// Mirrors `ReadFromMergeTree::describeIndexes`. The number of selected ranges is not in the
    /// plan, so the `Ranges:` line is not printed.
    void renderIndexes(const PlanView & node, const String & prefix)
    {
        const auto indexes = node.at(PlanJSONKeys::indexes).elements();
        if (indexes.empty())
            return;

        const String indent = "  ";
        out << prefix << "Indexes:\n";

        for (size_t i = 0; i < indexes.size(); ++i)
        {
            const auto & index = indexes[i];
            out << prefix << indent << index.at(PlanJSONKeys::type).text() << "\n";

            if (String name = index.at(PlanJSONKeys::name).text(); !name.empty())
                out << prefix << indent << indent << "Name: " << name << "\n";
            if (String description = index.at(PlanJSONKeys::description).text(); !description.empty())
                out << prefix << indent << indent << "Description: " << description << "\n";

            if (const auto keys = index.at(PlanJSONKeys::keys).elements(); !keys.empty())
            {
                out << prefix << indent << indent << "Keys:\n";
                for (const auto & key : keys)
                    out << prefix << indent << indent << indent << key.text() << "\n";
            }

            if (String condition = index.at(PlanJSONKeys::condition).text(); !condition.empty())
                out << prefix << indent << indent << "Condition: " << condition << "\n";

            /// What an index started from is what the one before it left, so the first has none.
            const auto print_selected = [&](std::string_view title, const char * selected_key, const char * initial_key)
            {
                out << prefix << indent << indent << title << ": " << index.at(selected_key).text();
                if (i)
                    out << "/" << index.at(initial_key).text();
                out << "\n";
            };
            print_selected("Parts", PlanJSONKeys::selected_parts, PlanJSONKeys::initial_parts);
            print_selected("Granules", PlanJSONKeys::selected_granules, PlanJSONKeys::initial_granules);

            if (String algorithm = index.at(PlanJSONKeys::search_algorithm).text(); !algorithm.empty())
                out << prefix << indent << indent << "Search Algorithm: " << algorithm << "\n";

            if (const auto distributed = index.at(PlanJSONKeys::distributed).elements(); !distributed.empty())
            {
                out << prefix << indent << indent << "Distributed:\n";
                for (const auto & replica : distributed)
                    for (const char * key : {PlanJSONKeys::parts_send, PlanJSONKeys::parts_received, PlanJSONKeys::granules_send, PlanJSONKeys::granules_received})
                        out << prefix << indent << indent << indent << key << ": " << replica.at(key).text() << "\n";
            }
        }
    }

    /// Mirrors `ReadFromMergeTree::describeProjections`, which `EXPLAIN ANALYZE` prints with
    /// `projections = 1`. The plan always holds them, so they are always printed.
    void renderProjections(const PlanView & node, const String & prefix)
    {
        const auto projections = node.at(PlanJSONKeys::projections).elements();
        if (projections.empty())
            return;

        const String indent = "  ";
        out << prefix << "Projections:\n";

        for (const auto & projection : projections)
        {
            out << prefix << indent << "Name: " << projection.at(PlanJSONKeys::name).text() << "\n";

            for (const char * key : {PlanJSONKeys::description, PlanJSONKeys::condition, PlanJSONKeys::search_algorithm})
                if (String value = projection.at(key).text(); !value.empty())
                    out << prefix << indent << indent << key << ": " << value << "\n";

            const std::array<std::pair<const char *, const char *>, 5> counts = {{
                {"Parts", PlanJSONKeys::selected_parts},
                {"Marks", PlanJSONKeys::selected_marks},
                {"Ranges", PlanJSONKeys::selected_ranges},
                {"Rows", PlanJSONKeys::selected_rows},
                {"Filtered Parts", PlanJSONKeys::filtered_parts},
            }};
            for (const auto & [title, key] : counts)
                out << prefix << indent << indent << title << ": " << projection.at(key).text() << "\n";
        }
    }

    void renderStatistics(const PlanView & statistics, const VectorWithMemoryTracking<MetricGroupKey> & groups, const String & prefix)
    {
        for (const auto key : groups)
        {
            const auto & placement = placementOf(key);
            const auto group = placed(statistics, placement.kind, placement.field);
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

        renderIO(statistics.at(placementOf(MetricGroupKey::IO).field), prefix);
        if (collected_time)
        {
            renderTime(statistics.at(placementOf(MetricGroupKey::Time).field), prefix);
            renderConcurrency(statistics.at(placementOf(MetricGroupKey::Concurrency).field), prefix);
        }

        renderStages(statistics, prefix);
    }

    /// Mirrors `printRuntimeFilterGroup`: the type, then the reason if the filter is disabled, then the
    /// optional details, e.g. `Runtime filter (disabled: bloom filter saturated, size 524.29 KB, set bits 0.07%)`.
    /// The bytes the step spilled. A join also tells how much from each side on the line of that side.
    void renderSpill(const PlanView & spilled, const String & prefix)
    {
        out << prefix << toString(MetricGroupKey::Spill) << ": " << toString(MetricKey::Spilled) << " "
            << formatMetricValue(MetricKey::Spilled, spilled) << "\n";
    }

    void renderRuntimeFilter(const PlanView & group, const String & prefix)
    {
        out << prefix << toString(MetricGroupKey::RuntimeFilter) << " (" << group.at(fieldName(MetricKey::FilterType)).text();
        if (String reason = group.at(fieldName(MetricKey::Reason)).text(); !reason.empty())
            out << ": " << reason;
        if (String replaced = group.at(fieldName(MetricKey::ReplacedFilterType)).text(); !replaced.empty())
            out << ", replaced " << replaced;
        /// Not rounded, to compare it with `join_runtime_filter_exact_values_limit`.
        if (const UInt64 unique_keys = group.at(fieldName(MetricKey::UniqueKeys)).unsignedNumber())
            out << ", " << unique_keys << " " << toString(MetricKey::UniqueKeys);

        for (size_t i = 0; i < group.size(); ++i)
        {
            const auto name = group.nameAt(i);
            const auto key = metricOfField(name);
            if (key == MetricKey::FilterType || key == MetricKey::Reason || key == MetricKey::ReplacedFilterType
                || key == MetricKey::UniqueKeys)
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

    /// Mirrors `printTimeGroup`.
    void renderTime(const PlanView & time, const String & prefix)
    {
        const auto print_part = [&](std::string_view name, const char * time_key, const char * share_key)
        {
            out << name << " " << formatMetricValue(MetricKey::Time, time.at(time_key))
                << " (" << formatMetricValue(MetricKey::TimeShare, time.at(share_key)) << ")";
        };

        out << prefix << "Time: ";
        print_part("step", PlanJSONKeys::step_time_ns, PlanJSONKeys::step_time_share);
        out << " · ";
        print_part("branch", PlanJSONKeys::branch_time_ns, PlanJSONKeys::branch_time_share);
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
    void renderStages(const PlanView & statistics, const String & prefix)
    {
        VectorWithMemoryTracking<std::pair<std::string_view, PlanView>> stages;
        for (const auto & placement : stagePlacements())
            if (const auto stage = placed(statistics, placement.kind, placement.field); stageRan(stage))
                stages.emplace_back(placement.name, stage);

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

            /// What the step reported about the stage, such as the time a merge join spent sorting in it.
            for (const auto & part : formatMetrics(stage, FieldSet::StageReport))
                out << " · " << part;

            out << "\n";
        }
    }
};

/** planToASCII(query_plan) - renders the `query_plan` column of `system.query_log` as the text tree
  * that `EXPLAIN ANALYZE` prints. Best effort: it shows what the plan holds, so the query summary
  * header, which needs values that are not in the plan, is not printed.
  */
class FunctionPlanToASCII final : public IFunction
{
public:
    static constexpr auto name = "planToASCII";
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionPlanToASCII>(); }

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
             static_cast<FunctionArgumentDescriptor::TypeValidator>([](const IDataType & type) { return isTuple(type); }),
             nullptr,
             "Tuple"},
        };
        validateFunctionArguments(*this, arguments, mandatory_args);

        const auto & tuple_type = typeid_cast<const DataTypeTuple &>(*arguments[0].type);
        if (!tuple_type.hasExplicitNames() || !tuple_type.tryGetPositionByName(PlanJSONKeys::version))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The argument of function {} must be the `query_plan` column of `system.query_log`, a named tuple with a `Version`, got {}",
                getName(), arguments[0].type->getName());

        return std::make_shared<DataTypeString>();
    }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr &, size_t input_rows_count) const override
    {
        const auto & argument = arguments[0];

        auto result = ColumnString::create();
        result->reserve(input_rows_count);

        Field value;
        for (size_t row = 0; row < input_rows_count; ++row)
        {
            argument.column->get(row, value);
            const String rendered = render(PlanView(value, *argument.type));
            result->insertData(rendered.data(), rendered.size());
        }

        return result;
    }

private:
    static String render(const PlanView & plan)
    {
        const UInt64 version = plan.at(PlanJSONKeys::version).unsignedNumber();

        WriteBufferFromOwnString out;
        if (version == 0)
        {
            /// A `QueryStart` row, one of a query run without `log_query_plans`, or one whose plan
            /// could not be logged has no plan.
            return {};
        }
        else if (version != QueryPlanLogColumn::VERSION)
        {
            /// A query over the logs of several servers can meet a newer version during a rolling upgrade.
            /// One such row must not fail the whole query, so a version this server does not read renders
            /// as an error of its own row. For the same reason, a later version of this function has to
            /// keep reading every version written before.
            out << "Error: unsupported query plan version " << version << ", this server reads version " << QueryPlanLogColumn::VERSION << "\n";
        }
        else
            PlanRenderer(plan, out).render();

        /// Every line ends with a newline; the last one is dropped, as in the output of `EXPLAIN`, so
        /// that a row-per-line format does not add an empty line after the tree.
        String rendered = out.str();
        if (rendered.ends_with('\n'))
            rendered.pop_back();
        return rendered;
    }
};

}

REGISTER_FUNCTION(PlanToASCII)
{
    FunctionDocumentation::Description description = R"(
Renders a query plan, as written to the `query_plan` column of [`system.query_log`](/reference/system-tables/query_log) when the [`log_query_plans`](/reference/settings/session-settings/log-query#log_query_plans) setting is enabled, as the text tree that `EXPLAIN ANALYZE` prints.

The rendering is best effort: it shows the steps, their details, indexes, projections and per-step statistics that the plan holds. Projections are always shown, as `EXPLAIN ANALYZE projections = 1` does. The query summary that `EXPLAIN ANALYZE` prints above the tree is not shown, because the planning time, the rows and bytes read and the peak memory usage are not part of the plan. They are in other columns of `system.query_log`.

The column stores a statistic that does not apply to a step as zero, so a statistic that is zero is not shown, except for the rows and bytes of `I/O`. The time and the concurrency of the steps are shown when the query collected them.

A row without a plan, such as a `QueryStart` row or one whose plan could not be logged, renders as an empty string. A plan of a version that this server does not read renders as `Error: ` followed by the reason, so that one such row does not fail a query over many rows.
    )";
    FunctionDocumentation::Syntax syntax = "planToASCII(query_plan)";
    FunctionDocumentation::Arguments arguments = {
        {"query_plan", "The query plan, as stored in the `query_plan` column of `system.query_log`.", {"Tuple"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"The query plan as a text tree.", {"String"}};
    FunctionDocumentation::Examples examples = {
        {
            "Render the plan of the last query that logged one",
            R"(
SELECT count() FROM numbers(1000) WHERE number % 3 = 0 SETTINGS log_query_plans = 1 FORMAT Null;
SYSTEM FLUSH LOGS query_log;

SELECT planToASCII(query_plan)
FROM system.query_log
WHERE type = 'QueryFinish' AND query_plan.Version != 0
ORDER BY event_time_microseconds DESC
LIMIT 1
FORMAT TSVRaw
            )",
            R"DOCS_MD(
Output: count()

Expression ((Project names + Projection))
│  I/O: rows 1 → 1 · 8 B → 8 B
│    time 1.15 us (0.27%) · parallelism 0.95/1
└──Aggregating
   │  Keys:
   │  Aggregates: count()
   │  Skip merging: 0
   │  Memory: bytes 4.10 KB
   │  I/O: rows 334 → 1 (0.30%) · 0 B → 8 B
   │    Stage (partial aggregation): time 48.86 us (11.48%) · parallelism 1.00/1
   │    Stage (final aggregation): time 6.38 us (1.50%) · parallelism 0.98/1
   └──Expression (Before GROUP BY)
      │  I/O: rows 334 → 334
      │    time 1.09 us (0.26%) · parallelism 0.95/1
      └──Filter ((WHERE + Change column names to column identifiers))
         │  Filter column: number MOD 3 = 0
         │  I/O: rows 1.00 thousand → 334 (33.40%) · 8.00 KB → 0 B
         │    time 13.05 us (3.07%) · parallelism 0.99/1
         └──ReadFromSystemNumbers
               Output: number
               I/O: rows 0 → 1.00 thousand · 0 B → 8.00 KB
                 time 17.52 us (4.12%) · parallelism 0.99/1
            )DOCS_MD"
        }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {26, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Other;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionPlanToASCII>(documentation);
}

}
