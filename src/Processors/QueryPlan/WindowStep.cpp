#include <Common/VectorWithMemoryTracking.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <Core/Block.h>
#include <Core/Field.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/IDataType.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ExpressionActions.h>
#include <Parsers/NullsAction.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/WindowStep.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/Transforms/WindowTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <WindowFunctions/WindowFunctionFactory.h>
#include <Common/JSONBuilder.h>
#include <Common/UnorderedSetWithMemoryTracking.h>

#include <ranges>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int SUPPORT_IS_DISABLED;
}

namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsUInt64 window_sliding_aggregation_min_frame_rows;
}

static ITransformingStep::Traits getTraits(bool preserves_sorting)
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = false,
            .preserves_number_of_streams = true,
            .preserves_sorting = preserves_sorting,
        },
        {
            .preserves_number_of_rows = true
        }
    };
}

static Block addWindowFunctionResultColumns(const Block & block,
    const VectorWithMemoryTracking<WindowFunctionDescription> & window_functions)
{
    auto result = block;

    for (const auto & f : window_functions)
    {
        ColumnWithTypeAndName column_with_type;
        column_with_type.name = f.column_name;
        column_with_type.type = f.getResultType();
        column_with_type.column = column_with_type.type->createColumn();

        result.insert(column_with_type);
    }

    return result;
}

WindowStep::WindowStep(
    const SharedHeader & input_header_,
    const WindowDescription & window_description_,
    const VectorWithMemoryTracking<WindowFunctionDescription> & window_functions_,
    bool streams_fan_out_,
    const SortingStep::Settings & sort_settings_,
    const WindowFunctionSettings & function_settings_)
    : ITransformingStep(input_header_, std::make_shared<const Block>(addWindowFunctionResultColumns(*input_header_, window_functions_)), getTraits(!streams_fan_out_))
    , window_description(window_description_)
    , window_functions(window_functions_)
    , streams_fan_out(streams_fan_out_)
    , sort_settings(sort_settings_)
    , function_settings(function_settings_)
{
    // We don't remove any columns, only add, so probably we don't have to update
    // the output DataStream::distinct_columns.

    window_description.checkValid();

}

void WindowStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    auto num_threads = pipeline.getNumThreads();

    // This resize is needed for cases such as `over ()` when we don't have a
    // sort node, and the input might have multiple streams. The sort node would
    // have resized it.
    if (window_description.full_sort_description.empty())
        pipeline.resize(1);

    /// The sorting step before the window sorts only the main stream, but `WindowTransform` also processes the totals,
    /// which an `arrayJoin` can expand into several unsorted rows.
    if (!window_description.full_sort_description.empty())
        SortingStep::fullSortStreams(
            pipeline, sort_settings, bindSortDescription(window_description.full_sort_description, pipeline.getHeader()), /*limit_=*/0,
            /*skip_partial_sort=*/false, /*threshold_tracker=*/nullptr, /*sort_totals=*/true);

    pipeline.addSimpleTransform(
        [&](const SharedHeader & /*header*/)
        {
            return std::make_shared<WindowTransform>(input_headers.front(), output_header, WindowTransformParams::create(*input_headers.front(), window_description, window_functions, function_settings));
        });

    if (streams_fan_out)
    {
        pipeline.resize(num_threads);
    }

    assertBlocksHaveEqualStructure(pipeline.getHeader(), *output_header,
        "WindowStep transform for '" + window_description.window_name + "'");

    /// Intentionally no `RuntimeDataflowStatisticsCollector` here: the window is computed on the
    /// initiator, so the columns it appends are never shipped by replicas. Collecting statistics at
    /// this point would count the window result as replica output and inflate the automatic
    /// parallel-replicas cost model. See `supportsDataflowStatisticsCollection` in the header.
}

void WindowStep::describeActions(FormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;
    settings.out << prefix << "Window: (";
    if (!window_description.partition_by.empty())
    {
        settings.out << "PARTITION BY ";
        for (size_t i = 0; i < window_description.partition_by.size(); ++i)
        {
            if (i > 0)
            {
                settings.out << ", ";
            }
            const auto & column_name = window_description.partition_by[i].column_name;
            settings.out << (settings.pretty ? QueryPlanFormat::formatColumnPretty(column_name, settings.pretty_names) : column_name);
        }
    }
    if (!window_description.partition_by.empty()
        && !window_description.order_by.empty())
    {
        settings.out << " ";
    }
    if (!window_description.order_by.empty())
    {
        settings.out << "ORDER BY ";
        dumpSortDescription(window_description.order_by, settings);
    }
    settings.out << ")\n";

    for (size_t i = 0; i < window_functions.size(); ++i)
    {
        settings.out << prefix << (i == 0 ? "Functions: "
                                          : "           ");
        const auto & column_name = window_functions[i].column_name;
        settings.out << (settings.pretty ? QueryPlanFormat::formatColumnPretty(column_name, settings.pretty_names) : column_name) << "\n";
    }
}

void WindowStep::describeActions(JSONBuilder::JSONMap & map) const
{
    if (!window_description.partition_by.empty())
    {
        auto partion_columns_array = std::make_unique<JSONBuilder::JSONArray>();
        for (const auto & descr : window_description.partition_by)
            partion_columns_array->add(descr.column_name);

        map.add("Partition By", std::move(partion_columns_array));
    }

    if (!window_description.order_by.empty())
        map.add("Sort Description", explainSortDescription(window_description.order_by));

    auto functions_array = std::make_unique<JSONBuilder::JSONArray>();
    for (const auto & func : window_functions)
        functions_array->add(func.column_name);

    map.add("Functions", std::move(functions_array));
}

void WindowStep::updateOutputHeader()
{
    output_header = std::make_shared<const Block>(addWindowFunctionResultColumns(*input_headers.front(), window_functions));

    window_description.checkValid();
}

const WindowDescription & WindowStep::getWindowDescription() const
{
    return window_description;
}

QueryPlanStepPtr WindowStep::clone() const
{
    return std::make_unique<WindowStep>(*this);
}

NameSet WindowStep::getReadColumns() const
{
    NameSet read;
    read.insert_range(window_description.full_sort_description | std::views::transform(&SortColumnDescription::column_name));
    for (const auto * window_actions : {&window_description.partition_by_actions, &window_description.order_by_actions})
        for (const auto & actions : *window_actions)
            if (actions)
                read.insert_range(actions->getRequiredColumnsNames());
    for (const auto & function : window_functions)
        read.insert_range(function.argument_names);
    return read;
}

IQueryPlanStep::UnneededInputPositions WindowStep::getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const
{
    /// The input columns come first in the output header, and the columns are found by name, so the first of each name stays.
    const auto & header = *input_headers.front();
    UnorderedSetWithMemoryTracking<size_t> read_positions;
    for (const auto & name : getReadColumns())
        read_positions.insert(header.getPositionByName(name));

    auto unneeded = unneeded_output_positions;
    std::erase_if(unneeded, [&](size_t position) { return position >= header.columns() || read_positions.contains(position); });

    /// A child asked for no columns could append one, which would not be the last column of the output.
    if (!unneeded.empty() && unneeded.size() == header.columns())
        std::erase(unneeded, header.getPositionByName(ExpressionActions::getSmallestColumn(header.getNamesAndTypesList()).name));

    return {std::move(unneeded)};
}

IQueryPlanStep::RemoveUnusedColumnsResult
WindowStep::removeUnusedColumns(const VectorWithMemoryTracking<size_t> & /*unneeded_output_positions*/, const VectorWithMemoryTracking<PrunedInput> & inputs)
{
    const auto & pruned = inputs.at(0);

    RemoveUnusedColumnsResult result;
    result.dropped_output_positions = pruned.dropped_positions;
    result.step_changed = !blocksHaveEqualStructure(*input_headers.front(), *pruned.header);

    if (result.step_changed)
        updateInputHeader(pruned.header, 0);

    return result;
}

static void serializeIntervalKind(const IntervalKind & kind, WriteBuffer & out)
{
    writeIntBinary(kind.toBinary(), out);
}

static IntervalKind deserializeIntervalKind(ReadBuffer & in)
{
    UInt8 kind = 0;
    readIntBinary(kind, in);
    return IntervalKind::fromBinary(kind);
}

static void serializeWindowFrame(const WindowFrame & frame, WriteBuffer & out, UInt64 step_version, UInt64 version)
{
    /// Step version 0 has no room for the `IntervalKind`, and a peer reading it would apply the count of
    /// units as a plain offset, so fail closed instead of shipping a frame it would evaluate differently.
    bool has_interval_kind = frame.begin_offset_interval_kind || frame.end_offset_interval_kind;
    if (has_interval_kind && step_version < 1)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "A Window step with an INTERVAL window frame offset requires query plan serialization version >= {} "
            "(Window step version 1), but the peer only supports version {}; all nodes must be upgraded",
            DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_WINDOW_FRAME_INTERVAL, version);

    UInt8 flags = 0;
    if (frame.is_default)
        flags |= 1;
    if (frame.begin_preceding)
        flags |= 2;
    if (frame.end_preceding)
        flags |= 4;
    if (frame.begin_offset_interval_kind)
        flags |= 8;
    if (frame.end_offset_interval_kind)
        flags |= 16;
    writeIntBinary(flags, out);

    writeIntBinary(static_cast<UInt8>(frame.type), out);
    writeIntBinary(static_cast<UInt8>(frame.begin_type), out);
    writeIntBinary(static_cast<UInt8>(frame.end_type), out);

    writeFieldBinary(frame.begin_offset, out);
    writeFieldBinary(frame.end_offset, out);

    if (frame.begin_offset_interval_kind)
        serializeIntervalKind(*frame.begin_offset_interval_kind, out);
    if (frame.end_offset_interval_kind)
        serializeIntervalKind(*frame.end_offset_interval_kind, out);
}

static WindowFrame deserializeWindowFrame(ReadBuffer & in, UInt64 step_version)
{
    WindowFrame frame;

    UInt8 flags = 0;
    readIntBinary(flags, in);
    frame.is_default = bool(flags & 1);
    frame.begin_preceding = bool(flags & 2);
    frame.end_preceding = bool(flags & 4);
    bool has_begin_interval_kind = bool(flags & 8);
    bool has_end_interval_kind = bool(flags & 16);

    if ((has_begin_interval_kind || has_end_interval_kind) && step_version < 1)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "WindowStep: INTERVAL window frame offset is not expected in Window step version {}", step_version);

    /// The plan may be client-supplied (TCPHandler::receiveQueryPlan), so reject out-of-range enum
    /// values instead of casting an arbitrary byte into the enum (which downstream switches would not
    /// handle).
    UInt8 type = 0;
    readIntBinary(type, in);
    if (type > static_cast<UInt8>(WindowFrame::FrameType::RANGE))
        throw Exception(ErrorCodes::INCORRECT_DATA, "WindowStep: invalid window frame type {}", static_cast<UInt16>(type));
    frame.type = static_cast<WindowFrame::FrameType>(type);

    UInt8 begin_type = 0;
    readIntBinary(begin_type, in);
    if (begin_type > static_cast<UInt8>(WindowFrame::BoundaryType::Offset))
        throw Exception(ErrorCodes::INCORRECT_DATA, "WindowStep: invalid window frame begin boundary type {}", static_cast<UInt16>(begin_type));
    frame.begin_type = static_cast<WindowFrame::BoundaryType>(begin_type);
    /// The parser forbids these two boundaries, and `WindowFrame::checkValid` only asserts it.
    if (frame.begin_type == WindowFrame::BoundaryType::Unbounded && !frame.begin_preceding)
        throw Exception(ErrorCodes::INCORRECT_DATA, "WindowStep: window frame start cannot be UNBOUNDED FOLLOWING");

    UInt8 end_type = 0;
    readIntBinary(end_type, in);
    if (end_type > static_cast<UInt8>(WindowFrame::BoundaryType::Offset))
        throw Exception(ErrorCodes::INCORRECT_DATA, "WindowStep: invalid window frame end boundary type {}", static_cast<UInt16>(end_type));
    frame.end_type = static_cast<WindowFrame::BoundaryType>(end_type);
    if (frame.end_type == WindowFrame::BoundaryType::Unbounded && frame.end_preceding)
        throw Exception(ErrorCodes::INCORRECT_DATA, "WindowStep: window frame end cannot be UNBOUNDED PRECEDING");

    frame.begin_offset = readFieldBinary(in);
    frame.end_offset = readFieldBinary(in);

    if (has_begin_interval_kind)
        frame.begin_offset_interval_kind = deserializeIntervalKind(in);
    if (has_end_interval_kind)
        frame.end_offset_interval_kind = deserializeIntervalKind(in);

    return frame;
}

static void serializeWindowFunctions(
    const VectorWithMemoryTracking<WindowFunctionDescription> & window_functions, const IQueryPlanStep::Serialization & ctx)
{
    WriteBuffer & out = ctx.out;
    writeVarUInt(window_functions.size(), out);
    for (const auto & func : window_functions)
    {
        /// `column_name` is the rendered call (`calculateActionNodeName`), not a structural field, and
        /// normalizing it only erases the table qualifier's index: the shard rewrite also inlines aliases
        /// and `JOIN USING`, so two equivalent steps can still render it differently. A cache key leaves it
        /// out and keeps what the call is made of - the arguments, the function and its parameters, all
        /// written below - which is what the rendered name is a rendering of.
        if (ctx.for_cache_key)
            writeStringBinary(String{}, out);
        else
            writeStringBinary(func.column_name, out);

        /// Argument types are not serialized: they are derived from the input columns on deserialize
        /// (see `deserializeWindowFunctions`), which both avoids trusting client-supplied types and
        /// rebuilds the aggregate exactly as the planner does.
        writeVarUInt(func.argument_names.size(), out);
        for (const auto & argument_name : func.argument_names)
            ctx.writeColumnName(argument_name);

        writeStringBinary(func.getFunctionName(), out);

        /// Serialize the parameters the planner preserved, not `aggregate_function->getParameters()`:
        /// some parametric aggregates (e.g. `groupArrayMovingSum`, `groupArrayMovingAvg`,
        /// `mannWhitneyUTest`, `kolmogorovSmirnovTest`) do not round-trip their parameters through
        /// `getParameters`, which would silently rebuild a different function on the worker. This mirrors
        /// `serializeAggregateDescriptions`.
        writeVarUInt(func.function_parameters.size(), out);
        for (const auto & param : func.function_parameters)
            writeFieldBinary(param, out);
    }
}

static VectorWithMemoryTracking<WindowFunctionDescription>
deserializeWindowFunctions(ReadBuffer & in, const Block & input_header)
{
    UInt64 num_functions = 0;
    readVarUInt(num_functions, in);

    VectorWithMemoryTracking<WindowFunctionDescription> window_functions;
    for (size_t function_num = 0; function_num < num_functions; ++function_num)
    {
        auto & func = window_functions.emplace_back();
        readStringBinary(func.column_name, in);

        UInt64 num_argument_names = 0;
        readVarUInt(num_argument_names, in);
        for (size_t argument_num = 0; argument_num < num_argument_names; ++argument_num)
            readStringBinary(func.argument_names.emplace_back(), in);

        /// The plan may come from an untrusted client (TCPHandler::receiveQueryPlan). Derive the argument
        /// types from the actual input columns rather than trusting the wire: WindowTransform sizes its
        /// argument workspace from argument_names and the aggregate reads those columns by position and
        /// casts them to its argument types, so types that disagree with the real columns would cause an
        /// out-of-bounds read or an invalid cast. Deriving from the header also rebuilds the aggregate
        /// exactly as the planner did, which uses the argument column types.
        func.argument_types.resize(func.argument_names.size());
        for (size_t i = 0; i < func.argument_names.size(); ++i)
        {
            if (!input_header.has(func.argument_names[i]))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "WindowStep: argument column '{}' is not present in the input header", func.argument_names[i]);

            func.argument_types[i] = input_header.getByName(func.argument_names[i]).type;
        }

        String function_name;
        readStringBinary(function_name, in);

        UInt64 num_parameters = 0;
        readVarUInt(num_parameters, in);
        for (size_t param_num = 0; param_num < num_parameters; ++param_num)
            func.function_parameters.push_back(readFieldBinary(in));

        if (WindowFunctionFactory::instance().isWindowFunctionName(function_name))
        {
            func.general_function = WindowFunctionFactory::instance().get(
                function_name,
                NullsAction::EMPTY,
                func.argument_types,
                func.function_parameters);
        }
        else
        {
            AggregateFunctionProperties properties;
            func.aggregate_function = AggregateFunctionFactory::instance().get(
                function_name,
                NullsAction::EMPTY,
                func.argument_types,
                func.function_parameters,
                properties);
        }
    }

    return window_functions;
}

void WindowStep::serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const
{
    sort_settings.updatePlanSettings(settings, version);
    if (version >= DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_WINDOW_SLIDING_AGGREGATION)
        settings[QueryPlanSerializationSetting::window_sliding_aggregation_min_frame_rows] = function_settings.sliding_aggregation_min_frame_rows;
}

void WindowStep::serialize(Serialization & ctx) const
{
    UInt8 flags = 0;
    if (streams_fan_out)
        flags |= 1;
    writeIntBinary(flags, ctx.out);

    /// `window_name` is the rendered window definition (`calculateWindowNodeActionName`) and is left out of
    /// a cache key for the same reason as a window function's rendered name: normalizing it erases only the
    /// qualifier's index, while the shard rewrite also inlines aliases and `JOIN USING`. What it renders -
    /// the partition, the order and the frame - is serialized structurally right below, so nothing is lost.
    if (ctx.for_cache_key)
        writeStringBinary(String{}, ctx.out);
    else
        writeStringBinary(window_description.window_name, ctx.out);

    serializeSortDescription(window_description.partition_by, ctx.out, ctx.version, ctx.for_cache_key, ctx.input_header);
    serializeSortDescription(window_description.order_by, ctx.out, ctx.version, ctx.for_cache_key, ctx.input_header);

    serializeWindowFrame(window_description.frame, ctx.out, ctx.step_version, ctx.version);

    serializeWindowFunctions(window_functions, ctx);
}

QueryPlanStepPtr WindowStep::deserialize(Deserialization & ctx)
{
    if (ctx.input_headers.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "WindowStep must have one input stream");

    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);
    bool streams_fan_out = bool(flags & 1);

    WindowDescription window_description;
    readStringBinary(window_description.window_name, ctx.in);

    deserializeSortDescription(window_description.partition_by, ctx.in, ctx.max_type_complexity);
    deserializeSortDescription(window_description.order_by, ctx.in, ctx.max_type_complexity);

    window_description.frame = deserializeWindowFrame(ctx.in, ctx.step_version);

    /// `full_sort_description` is not serialized: it is the concatenation of PARTITION BY and
    /// ORDER BY, reconstructed here exactly as the planner builds it (see PlannerWindowFunctions).
    window_description.full_sort_description = window_description.partition_by;
    window_description.full_sort_description.insert(
        window_description.full_sort_description.end(),
        window_description.order_by.begin(),
        window_description.order_by.end());

    window_description.window_functions = deserializeWindowFunctions(ctx.in, *ctx.input_headers.front());

    return std::make_unique<WindowStep>(
        ctx.input_headers.front(),
        window_description,
        window_description.window_functions,
        streams_fan_out,
        SortingStep::Settings(ctx.settings),
        WindowFunctionSettings::create(ctx.settings));
}

void registerWindowStep(QueryPlanStepRegistry & registry);
void registerWindowStep(QueryPlanStepRegistry & registry)
{
    registry.registerStep("Window", WindowStep::deserialize,
        {{0, 0}, {1, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_WINDOW_FRAME_INTERVAL}});
}

}
