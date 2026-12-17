#include <Processors/QueryPlan/ArrayJoinStep.h>
#include <Core/ProtocolDefines.h>
#include <Formats/FormatSettings.h>
#include <Interpreters/SetSerialization.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <Functions/FunctionFactory.h>
#include <Functions/IFunctionAdaptors.h>
#include <Functions/array/emptyArrayToSingle.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Transforms/ArrayJoinTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Interpreters/ArrayJoinAction.h>
#include <Interpreters/ExpressionActions.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <Common/JSONBuilder.h>
#include <Common/VectorWithMemoryTracking.h>
namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int SUPPORT_IS_DISABLED;
}

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsNonZeroUInt64 max_block_size;
}

static constexpr std::string_view sizes_subcolumn = "size0";

static ITransformingStep::Traits getTraits()
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = false,
            .preserves_number_of_streams = true,
            .preserves_sorting = false,
        },
        {
            .preserves_number_of_rows = false,
        }
    };
}

ArrayJoinStep::ArrayJoinStep(const SharedHeader & input_header_, ArrayJoin array_join_, bool is_unaligned_, size_t max_block_size_, bool enable_lazy_columns_replication_, NameSet only_sizes_columns_)
    : ITransformingStep(
        input_header_,
        std::make_shared<const Block>(ArrayJoinTransform::transformHeader(*input_header_, array_join_.columns, only_sizes_columns_)),
        getTraits())
    , array_join(std::move(array_join_))
    , is_unaligned(is_unaligned_)
    , max_block_size(max_block_size_)
    , enable_lazy_columns_replication(enable_lazy_columns_replication_)
    , only_sizes_columns(std::move(only_sizes_columns_))
{
}

void ArrayJoinStep::updateOutputHeader()
{
    output_header = std::make_shared<const Block>(ArrayJoinTransform::transformHeader(*input_headers.front(), array_join.columns, only_sizes_columns));
}

std::optional<ActionsDAG> ArrayJoinStep::toActionsDAG() const
{
    if (is_unaligned)
        return {};

    ActionsDAG dag(getInputHeaders().front()->getNamesAndTypesList());
    for (const auto & name : array_join.columns)
    {
        const auto * array = &dag.findInOutputs(name);
        /// the step reads the sizes and does not return the column
        if (only_sizes_columns.contains(name))
        {
            std::erase(dag.getOutputs(), array);
            continue;
        }
        if (array_join.is_left)
        {
            if (!isArray(array->result_type))
                return {};
            array = &dag.addFunction(std::make_shared<FunctionToOverloadResolverAdaptor>(FunctionEmptyArrayToSingle::createImpl()), {array}, {});
        }
        /// the alias keeps the column name, the index still sees arrayJoin(col)
        dag.addOrReplaceInOutputs(dag.addAlias(dag.addArrayJoin(*array, {}), name));
    }
    return dag;
}

const ActionsDAG::Node & ArrayJoinStep::addNonEmptyCondition(ActionsDAG & dag) const
{
    ActionsDAG::NodeRawConstPtrs not_empty;
    for (const auto & name : array_join.columns)
    {
        /// a sizes-only column can be the sizes already
        const auto * sizes = &dag.findInOutputs(name);
        if (sizes->result_type->tryGetSubcolumnType(sizes_subcolumn))
        {
            const DataTypePtr string_type = make_intrusive<DataTypeString>();
            const auto & subcolumn = dag.addColumn(string_type->createColumnConst(1, String(sizes_subcolumn)), string_type, String(sizes_subcolumn));
            sizes = &dag.addFunction(FunctionFactory::instance().get("getSubcolumn", nullptr), {sizes, &subcolumn}, {});
        }

        const auto & zero = dag.addColumn(sizes->result_type->createColumnConst(1, Field(UInt64(0))), sizes->result_type, "0");
        not_empty.push_back(&dag.addFunction(FunctionFactory::instance().get("notEquals", nullptr), {sizes, &zero}, {}));
    }

    /// the join drops a row only when all its arrays are empty
    if (not_empty.size() == 1)
        return *not_empty.front();
    return dag.addFunction(FunctionFactory::instance().get("or", nullptr), std::move(not_empty), {});
}

NameSet ArrayJoinStep::getReadColumns() const
{
    NameSet names(array_join.columns.begin(), array_join.columns.end());
    if (element_filter)
        for (const auto & name : element_filter->getRequiredColumnsNames())
            names.insert(name);
    return names;
}

bool ArrayJoinStep::canRemoveUnusedColumns() const
{
    /// The step finds the columns it reads by name.
    const auto & header = *input_headers.front();
    return std::ranges::all_of(getReadColumns(), [&](const String & name)
    {
        return std::ranges::count_if(header, [&](const auto & column) { return column.name == name; }) == 1;
    });
}

VectorWithMemoryTracking<size_t> ArrayJoinStep::getInputPositionsOfOutputs() const
{
    const auto & header = *input_headers.front();
    VectorWithMemoryTracking<size_t> positions;
    for (size_t position = 0; position < header.columns(); ++position)
        if (!only_sizes_columns.contains(header.getByPosition(position).name))
            positions.push_back(position);
    return positions;
}

IQueryPlanStep::UnneededInputPositions ArrayJoinStep::getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const
{
    const auto & header = *input_headers.front();
    const auto input_positions = getInputPositionsOfOutputs();
    const auto read_columns = getReadColumns();

    VectorWithMemoryTracking<size_t> unneeded;
    for (size_t output_position : unneeded_output_positions)
    {
        size_t input_position = input_positions.at(output_position);
        if (!read_columns.contains(header.getByPosition(input_position).name))
            unneeded.push_back(input_position);
    }
    return {std::move(unneeded)};
}

IQueryPlanStep::RemoveUnusedColumnsResult
ArrayJoinStep::removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs)
{
    const auto & pruned = inputs.at(0);
    const auto & header = *input_headers.front();
    const auto input_positions = getInputPositionsOfOutputs();
    const bool can_use_only_sizes = !is_unaligned && !element_filter;

    RemoveUnusedColumnsResult result;
    for (size_t output_position = 0; output_position < input_positions.size(); ++output_position)
    {
        const size_t input_position = input_positions[output_position];
        const auto & name = header.getByPosition(input_position).name;

        /// nothing reads the elements of this array
        const bool only_sizes = can_use_only_sizes
            && std::ranges::binary_search(unneeded_output_positions, output_position)
            && std::ranges::contains(array_join.columns, name);
        if (only_sizes)
            only_sizes_columns.insert(name);

        if (only_sizes || std::ranges::binary_search(pruned.dropped_positions, input_position))
            result.dropped_output_positions.push_back(output_position);
    }
    result.step_changed = !result.dropped_output_positions.empty() || !blocksHaveEqualStructure(header, *pruned.header);

    if (result.step_changed)
        updateInputHeader(pruned.header, 0);

    return result;
}

VectorWithMemoryTracking<IQueryPlanStep::ColumnsToSubcolumns> ArrayJoinStep::getNeededSubcolumns(const ColumnsToSubcolumns & needed) const
{
    /// the step finds the columns it reads by name
    if (!canRemoveUnusedColumns())
        return {};

    const auto & header = *input_headers.front();
    const auto input_positions = getInputPositionsOfOutputs();
    const auto read_columns = getReadColumns();

    ColumnsToSubcolumns result;
    for (const auto & [output_position, subcolumns] : needed)
    {
        const size_t input_position = input_positions.at(output_position);
        if (!read_columns.contains(header.getByPosition(input_position).name))
            result.emplace(input_position, subcolumns);
    }

    for (const auto & name : only_sizes_columns)
    {
        const size_t position = header.getPositionByName(name);
        if (header.getByPosition(position).type->tryGetSubcolumnType(sizes_subcolumn))
            result.emplace(position, NameOrderedSet{String(sizes_subcolumn)});
    }

    return {std::move(result)};
}

IQueryPlanStep::ReplacedColumns ArrayJoinStep::replaceColumnsWithSubcolumns(
    const ColumnsToSubcolumns & /*needed*/, const VectorWithMemoryTracking<ReplacedColumns> & replaced)
{
    /// the input header is the old one here
    const auto & header = *input_headers.front();
    const auto input_positions = getInputPositionsOfOutputs();

    ReplacedColumns result;
    for (const auto & [input_position, subcolumns] : replaced.at(0))
    {
        const auto & name = header.getByPosition(input_position).name;
        if (!only_sizes_columns.contains(name))
        {
            const size_t output_position = std::ranges::find(input_positions, input_position) - input_positions.begin();
            result.emplace(output_position, subcolumns);
            continue;
        }

        /// the step reads the sizes in place of the array
        const auto & sizes = subcolumns.at(String(sizes_subcolumn));
        std::ranges::replace(array_join.columns, name, sizes);
        only_sizes_columns.erase(name);
        only_sizes_columns.insert(sizes);
    }

    return result;
}

void ArrayJoinStep::setElementFilter(ActionsDAG filter_dag, String filter_column_name, bool remove_filter_column)
{
    element_filter = std::move(filter_dag);
    element_filter_column_name = std::move(filter_column_name);
    remove_element_filter_column = remove_filter_column;
}

void ArrayJoinStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    auto array_join_actions = std::make_shared<ArrayJoinAction>(array_join.columns, array_join.is_left, is_unaligned, max_block_size, enable_lazy_columns_replication);
    array_join_actions->only_sizes_columns = only_sizes_columns;
    if (element_filter)
    {
        array_join_actions->element_filter = std::make_shared<ExpressionActions>(element_filter->clone(), settings.getActionsSettings());
        array_join_actions->element_filter_column_name = element_filter_column_name;
    }
    /// A standalone FilterStep is a pass-through on the totals stream, so the fused filter must be too -
    /// run the totals stream through an action without the element filter.
    auto totals_actions = element_filter
        ? std::make_shared<ArrayJoinAction>(array_join.columns, array_join.is_left, is_unaligned, max_block_size, enable_lazy_columns_replication)
        : array_join_actions;
    totals_actions->only_sizes_columns = only_sizes_columns;
    pipeline.addSimpleTransform([&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type)
    {
        bool on_totals = stream_type == QueryPipelineBuilder::StreamType::Totals;
        return std::make_shared<ArrayJoinTransform>(header, on_totals ? totals_actions : array_join_actions, on_totals);
    });
}

void ArrayJoinStep::describeActions(FormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;
    bool first = true;

    settings.out << prefix << (array_join.is_left ? "LEFT " : "") << "ARRAY JOIN ";
    for (const auto & column : array_join.columns)
    {
        if (!first)
            settings.out << ", ";
        first = false;


        settings.out << (settings.pretty ? QueryPlanFormat::formatColumnPretty(column, settings.pretty_names) : column);
        if (only_sizes_columns.contains(column))
            settings.out << " (only sizes)";
    }
    settings.out << '\n';

    if (element_filter)
    {
        settings.out << prefix << "Element filter column: " << element_filter_column_name;
        if (remove_element_filter_column)
            settings.out << " (removed)";
        settings.out << '\n';
        if (!settings.compact)
        {
            auto expression = std::make_shared<ExpressionActions>(element_filter->clone());
            expression->describeActions(settings.out, prefix);
        }
    }
}

void ArrayJoinStep::describeActions(JSONBuilder::JSONMap & map) const
{
    map.add("Left", array_join.is_left);

    auto columns_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & column : array_join.columns)
        columns_array->add(column);

    map.add("Columns", std::move(columns_array));

    if (!only_sizes_columns.empty())
    {
        auto only_sizes_array = std::make_unique<JSONBuilder::JSONArray>();
        for (const auto & column : array_join.columns)
            if (only_sizes_columns.contains(column))
                only_sizes_array->add(column);
        map.add("Only Sizes Columns", std::move(only_sizes_array));
    }

    if (element_filter)
    {
        map.add("Element Filter Column", element_filter_column_name);
        map.add("Removes Element Filter", remove_element_filter_column);
        auto expression = std::make_shared<ExpressionActions>(element_filter->clone());
        map.add("Element Filter Expression", expression->toTree());
    }
}

void ArrayJoinStep::serializeSettings(QueryPlanSerializationSettings & settings, UInt64 /*version*/) const
{
    settings[QueryPlanSerializationSetting::max_block_size] = max_block_size;
}

void ArrayJoinStep::serialize(Serialization & ctx) const
{
    /// The filter is serialized locally (e.g. calculateHashTableCacheKeys) and in plan fragments of plan-based
    /// parallel replicas, which go only to replicas that support `DBMS_QUERY_PLAN_SERIALIZATION_VERSION`
    /// (see `RemoteQueryExecutor`), which can read it. Fusion bails for distributed and serialized plans, so an older worker never receives it
    const bool serialize_filter = element_filter.has_value();

    /// an older peer cannot read the sizes-only columns
    if (!only_sizes_columns.empty() && ctx.step_version < 1)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "An ArrayJoin step that reads only the sizes of an array requires query plan serialization version >= {}, "
            "but the plan is serialized at version {}; all nodes must be upgraded",
            DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ARRAY_JOIN_ONLY_SIZES, ctx.version);

    UInt8 flags = 0;
    if (array_join.is_left)
        flags |= 1;
    if (is_unaligned)
        flags |= 2;
    /// Carried here rather than through serializeSettings: a step's settings object only ever holds
    /// the names that same step writes, and readers that predate this bit ignore it and keep doing
    /// eager replication, which is the correct fallback for a performance-only flag.
    if (enable_lazy_columns_replication)
        flags |= 4;
    if (serialize_filter)
        flags |= 8;
    if (serialize_filter && remove_element_filter_column)
        flags |= 16;
    if (!only_sizes_columns.empty())
        flags |= 32;

    writeIntBinary(flags, ctx.out);

    writeVarUInt(array_join.columns.size(), ctx.out);
    for (const auto & column : array_join.columns)
    {
        /// An array-joined column is named by the plan that built it (`__table1.arr` inside a shipped
        /// fragment, `__table2.arr` outside it), so a cache key takes its position in the input header
        /// instead - the same column sits in the same place in every build.
        if (ctx.for_cache_key)
        {
            const auto & header = *getInputHeaders().front();
            writeVarUInt(header.has(column) ? header.getPositionByName(column) : header.columns(), ctx.out);
        }
        else
            writeStringBinary(column, ctx.out);
    }

    if (!only_sizes_columns.empty())
        for (const auto & column : array_join.columns)
            writeIntBinary(static_cast<UInt8>(only_sizes_columns.contains(column)), ctx.out);

    if (serialize_filter)
    {
        if (ctx.for_cache_key)
            writeIntBinary(
                element_filter->getOutputIdentity(
                    element_filter_column_name, ctx.input_header, ctx.registry.for_autopr_plan_matching, ctx.registry.folded_constants),
                ctx.out);
        else
            writeStringBinary(element_filter_column_name, ctx.out);
        element_filter->serialize(ctx.out, ctx.actions_dag_version, ctx.registry, ctx.input_header);
    }
}

QueryPlanStepPtr ArrayJoinStep::clone() const
{
    return std::make_unique<ArrayJoinStep>(*this);
}

QueryPlanStepPtr ArrayJoinStep::deserialize(Deserialization & ctx)
{
    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);

    bool is_left = bool(flags & 1);
    bool is_unaligned = bool(flags & 2);
    bool enable_lazy_columns_replication = bool(flags & 4);
    bool has_element_filter = bool(flags & 8);
    bool remove_element_filter_column = bool(flags & 16);
    bool has_only_sizes_columns = bool(flags & 32);

    if (has_only_sizes_columns && ctx.step_version < 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "ArrayJoinStep: sizes-only columns are not expected in ArrayJoin step version {}", ctx.step_version);

    /// the filter would read the elements of a sizes-only array
    if (has_only_sizes_columns && has_element_filter)
        throw Exception(ErrorCodes::INCORRECT_DATA, "ArrayJoinStep: an element filter cannot be combined with sizes-only columns");

    UInt64 num_columns = 0;
    readVarUInt(num_columns, ctx.in);

    ArrayJoin array_join;
    array_join.is_left = is_left;
    array_join.columns.resize(num_columns);

    for (auto & column : array_join.columns)
        readStringBinary(column, ctx.in);

    NameSet only_sizes_columns;
    if (has_only_sizes_columns)
    {
        for (const auto & column : array_join.columns)
        {
            UInt8 only_sizes = 0;
            readIntBinary(only_sizes, ctx.in);
            if (only_sizes)
                only_sizes_columns.insert(column);
        }
    }

    auto step = std::make_unique<ArrayJoinStep>(
        ctx.input_headers.front(),
        std::move(array_join),
        is_unaligned,
        ctx.settings[QueryPlanSerializationSetting::max_block_size],
        enable_lazy_columns_replication,
        std::move(only_sizes_columns));

    if (has_element_filter)
    {
        String filter_column_name;
        readStringBinary(filter_column_name, ctx.in);
        ActionsDAG filter_dag = ActionsDAG::deserialize(ctx.in, ctx.actions_dag_version, ctx.registry, ctx.context, ctx.max_type_complexity);
        step->setElementFilter(std::move(filter_dag), std::move(filter_column_name), remove_element_filter_column);
    }

    return step;
}

void registerArrayJoinStep(QueryPlanStepRegistry & registry);
void registerArrayJoinStep(QueryPlanStepRegistry & registry)
{
    const QueryPlanStepRegistry::StepVersions versions{{0, 0}, {1, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ARRAY_JOIN_ONLY_SIZES}};
    registry.registerStep("ArrayJoin", ArrayJoinStep::deserialize, versions);
}

}
