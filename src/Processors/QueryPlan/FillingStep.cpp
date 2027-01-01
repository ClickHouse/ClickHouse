#include <Processors/QueryPlan/FillingStep.h>
#include <Processors/QueryPlan/BoundActions.h>
#include <Formats/FormatSettings.h>
#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <DataTypes/DataTypeNullable.h>
#include <Processors/Transforms/FillingTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <IO/Operators.h>
#include <Interpreters/ExpressionActions.h>
#include <Common/JSONBuilder.h>
#include <Core/ProtocolDefines.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
    extern const int SUPPORT_IS_DISABLED;
}

/// Fill values are computed in `Float64`, so a generated value of a narrower float key can round onto an original one.
static bool fillValueMayRound(const Block & header, size_t position)
{
    WhichDataType which(removeNullable(header.getByPosition(position).type));
    return which.isFloat32() || which.isBFloat16();
}

/// A generated row defaults every key that is neither filled nor in the filling sorting prefix. Only such a key ahead of a
/// filled key loses its order: past the last filled key, a generated row already differs from its neighbours on a filled key.
/// A filled key whose generated value may round onto an original one does not separate the rows, so the prefix ends at it.
static size_t preservedSortPrefixSize(
    const Block & header, const PositionalSortDescriptionWithFill & sort_description, bool use_with_fill_by_sorting_prefix)
{
    size_t begin = 0;
    if (use_with_fill_by_sorting_prefix)
        while (begin < sort_description.columns.size() && !sort_description.fills.contains(begin))
            ++begin;

    size_t last_with_fill = begin;
    for (size_t i = begin; i < sort_description.columns.size(); ++i)
        if (sort_description.fills.contains(i))
            last_with_fill = i;

    for (size_t i = begin; i < sort_description.columns.size(); ++i)
    {
        if (!sort_description.fills.contains(i))
        {
            if (i < last_with_fill)
                return i;
        }
        else if (fillValueMayRound(header, sort_description.columns[i].column_number))
            return i + 1;
    }

    return sort_description.columns.size();
}

static bool sortingIsPreserved(
    const Block & header, const PositionalSortDescriptionWithFill & sort_description, bool use_with_fill_by_sorting_prefix)
{
    return preservedSortPrefixSize(header, sort_description, use_with_fill_by_sorting_prefix) == sort_description.columns.size();
}

static ITransformingStep::Traits getTraits(bool preserves_sorting)
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = true,
            .preserves_number_of_streams = true,
            .preserves_sorting = preserves_sorting,
        },
        {
            .preserves_number_of_rows = false,
        }
    };
}

/// A constant `ORDER BY` column stays constant.
static ColumnNumbers getSortPositions(const PositionalSortDescriptionWithFill & sort_description)
{
    ColumnNumbers positions;
    positions.reserve(sort_description.columns.size());
    for (const auto & column : sort_description.columns)
        positions.push_back(column.column_number);
    return positions;
}

FillingStep::FillingStep(
    SharedHeader input_header_,
    SortDescription sort_description_,
    std::optional<InterpolateDescription> interpolate_description_,
    bool use_with_fill_by_sorting_prefix_)
    : FillingStep(
          input_header_,
          PositionalSortDescriptionWithFill(sort_description_, *input_header_),
          std::move(interpolate_description_),
          use_with_fill_by_sorting_prefix_)
{
}

FillingStep::FillingStep(
    SharedHeader input_header_,
    PositionalSortDescriptionWithFill sort_description_,
    std::optional<InterpolateDescription> interpolate_description_,
    bool use_with_fill_by_sorting_prefix_)
    : ITransformingStep(
          input_header_,
          std::make_shared<const Block>(FillingTransform::transformHeader(*input_header_, getSortPositions(sort_description_))),
          getTraits(sortingIsPreserved(*input_header_, sort_description_, use_with_fill_by_sorting_prefix_)))
    , sort_description(std::move(sort_description_))
    , interpolate_description(std::move(interpolate_description_))
    , use_with_fill_by_sorting_prefix(use_with_fill_by_sorting_prefix_)
{
}

size_t FillingStep::getPreservedSortPrefixSize() const
{
    return preservedSortPrefixSize(*input_headers.front(), sort_description, use_with_fill_by_sorting_prefix);
}

void FillingStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    if (pipeline.getNumStreams() != 1)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "FillingStep expects single input");

    checkHeaderLayout(pipeline.getHeader(), *input_headers.front(), "the pipeline before FillingStep");

    pipeline.addSimpleTransform([&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
    {
        if (stream_type == QueryPipelineBuilder::StreamType::Totals)
            return std::make_shared<FillingNoopTransform>(header, sort_description);

        return std::make_shared<FillingTransform>(
            header, sort_description, interpolate_description,
            use_with_fill_by_sorting_prefix, settings.process_list_element);
    });

    if (dataflow_cache_updater)
        pipeline.addSimpleTransform([&](const SharedHeader & header)
                                    { return std::make_shared<RuntimeDataflowStatisticsCollector>(header, dataflow_cache_updater); });
}

void FillingStep::describeActions(FormatSettings & settings) const
{
    const String & prefix = settings.detail_prefix;
    settings.out << prefix;
    dumpSortDescription(getSortDescription(), settings);
    settings.out << '\n';
    if (interpolate_description)
    {
        auto expression = std::make_shared<ExpressionActions>(interpolate_description->actions->clone());
        if (!settings.compact)
            expression->describeActions(settings.out, prefix);
    }
}

void FillingStep::describeActions(JSONBuilder::JSONMap & map) const
{
    map.add("Sort Description", explainSortDescription(getSortDescription()));
    if (interpolate_description)
    {
        auto expression = std::make_shared<ExpressionActions>(interpolate_description->actions->clone());
        map.add("Expression", expression->toTree());
    }
}

void FillingStep::updateOutputHeader()
{
    const auto & input_header = *input_headers.front();
    sort_description.rebind(*output_header, input_header);
    if (interpolate_description)
        interpolate_description->rebind(*output_header, input_header);

    output_header = std::make_shared<const Block>(FillingTransform::transformHeader(input_header, getSortPositions(sort_description)));
}

QueryPlanStepPtr FillingStep::clone() const
{
    /// The `INTERPOLATE` expression is shared: it is immutable, and each transform makes its own copy.
    return std::make_unique<FillingStep>(*this);
}

void FillingStep::serialize(Serialization & ctx) const
{
    /// The fill columns are derived from the sort description, so only the latter travels.
    serializeSortDescription(getSortDescription(), ctx.out, ctx.version, ctx.for_cache_key, ctx.input_header);

    UInt8 flags = 0;
    if (use_with_fill_by_sorting_prefix)
        flags |= 1;
    if (interpolate_description)
        flags |= 2;
    writeIntBinary(flags, ctx.out);

    if (!interpolate_description)
        return;

    interpolate_description->actions->serialize(ctx.out, ctx.actions_dag_version, ctx.registry, ctx.input_header);

    /// The reader finds the result columns by the names of the DAG's outputs. They are the same columns
    /// unless the query's aliases renamed an output. Only the analyzer path is ever serialized and it builds
    /// the description with no aliases, so the two agree; refuse to ship a renamed description rather than
    /// let the reader rebuild a different one.
    const auto & header = *input_headers.front();
    const auto & outputs = interpolate_description->actions->getOutputs();
    bool derivable_from_actions = true;
    for (size_t i = 0; derivable_from_actions && i < outputs.size(); ++i)
        derivable_from_actions = outputs[i]->result_name == header.getByPosition(interpolate_description->result_positions[i]).name;

    if (!derivable_from_actions)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "Serialization of an INTERPOLATE description whose result columns do not match its expression "
            "outputs (for example renamed by query aliases) is not supported");

    /// Only what the reader cannot derive from the DAG travels: the name of the header column that each input
    /// reads. Everything else - the types and the result columns - is rebuilt from `actions` on the other
    /// side, so a stream cannot describe a fill that disagrees with its own DAG.
    /// The pairs are sorted because these bytes are also a plan cache key, and the order of the inputs is not significant.
    VectorWithMemoryTracking<std::pair<std::string_view, std::string_view>> required_columns;
    const auto & inputs = interpolate_description->actions->getInputs();
    required_columns.reserve(inputs.size());
    for (size_t i = 0; i < inputs.size(); ++i)
        required_columns.emplace_back(header.getByPosition(interpolate_description->input_positions[i]).name, inputs[i]->result_name);
    std::sort(required_columns.begin(), required_columns.end());

    writeVarUInt(required_columns.size(), ctx.out);
    for (const auto & [key, name] : required_columns)
    {
        /// Both halves can be planner-composed names.
        ctx.writeColumnName(String{key});
        ctx.writeColumnName(String{name});
    }
}

QueryPlanStepPtr FillingStep::deserialize(Deserialization & ctx)
{
    if (ctx.input_headers.size() != 1)
        throw Exception(ErrorCodes::INCORRECT_DATA, "FillingStep must have one input stream");

    SortDescription sort_description;
    deserializeSortDescription(sort_description, ctx.in, ctx.max_type_complexity);

    /// The planners add this step only when there is something to fill, and `FillingTransform` reads the
    /// first fill column unconditionally, so a description without one would take it out of range.
    if (std::none_of(sort_description.begin(), sort_description.end(), [](const auto & desc) { return desc.with_fill; }))
        throw Exception(ErrorCodes::INCORRECT_DATA, "FillingStep: no WITH FILL column in the sort description");

    UInt8 flags = 0;
    readIntBinary(flags, ctx.in);
    /// Fail closed on a flag bit this version does not know, rather than desynchronizing the stream.
    if (flags & ~UInt8(0x03))
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "FillingStep: unsupported flags {0:#04x}", UInt64(flags));

    std::optional<InterpolateDescription> interpolate_description;
    if (flags & 2)
    {
        auto actions = ActionsDAG::deserialize(ctx.in, ctx.actions_dag_version, ctx.registry, ctx.context, ctx.max_type_complexity);

        /// `FillingTransform` executes the expression on a single row and copies row 0 of each result,
        /// but `ARRAY JOIN` changes the number of rows (an empty array leaves none). The analyzer rejects
        /// it in `INTERPOLATE`, so a plan containing it did not come from a planner.
        if (actions.hasArrayJoin())
            throw Exception(ErrorCodes::INCORRECT_DATA, "FillingStep: ARRAY JOIN is not supported in INTERPOLATE");

        /// The plan may come from an untrusted client (`TCPHandler::receiveQueryPlan`), so the description
        /// is rebuilt from the DAG rather than taken from the wire. `FillingTransform` pairs the executed
        /// DAG's output columns with the result columns by position and stages each required column in
        /// a column of the type that the DAG expects, so a description that disagrees with its DAG would
        /// insert into a column of another type.
        const auto & input_header = *ctx.input_headers.front();
        const auto dag_required_columns = actions.getRequiredColumns();

        NameSet source_columns;
        UnorderedMapWithMemoryTracking<String, size_t> source_position_by_required_column;
        size_t num_required_columns = 0;
        readVarUInt(num_required_columns, ctx.in);

        /// The planner writes one pair per column that the expression requires, so the number of the pairs
        /// is known before they are read, and the serialized data cannot make this loop any longer than that.
        if (num_required_columns != dag_required_columns.size())
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "FillingStep: INTERPOLATE expects {} source columns, got {}",
                dag_required_columns.size(), num_required_columns);

        for (size_t i = 0; i < num_required_columns; ++i)
        {
            String key;
            String name;
            readStringBinary(key, ctx.in);
            readStringBinary(name, ctx.in);

            /// The key is the name of the column in the input header.
            if (!input_header.has(key))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "FillingStep: INTERPOLATE source column '{}' is not present in the input header", key);

            auto name_and_type = dag_required_columns.tryGetByName(name);
            if (!name_and_type)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "FillingStep: INTERPOLATE source column '{}' is not required by the interpolate expression", name);

            /// The transform stages the header column in a column of the expression's input type and
            /// `insertFrom`s one into the other, which is only defined when the two types are the same.
            /// The planner builds the expression's inputs from this very header, so they always are.
            const auto & header_type = input_header.getByName(key).type;
            if (!header_type->equals(*name_and_type->type))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "FillingStep: INTERPOLATE source column '{}' has type {} in the input header, but the "
                    "interpolate expression expects {}", key, header_type->getName(), name_and_type->type->getName());

            /// The type comes from the DAG, never from the wire: it decides the column the transform
            /// stages the value in before executing the expression.
            /// The planner gives every column required by the expression exactly one source, under its own key.
            /// The number of the pairs is checked above, so it is enough to refuse a repeated key and a repeated
            /// required column: either of them would leave a required column without a source, which
            /// the expression would find out only when `FillingTransform` executes it.
            if (!source_columns.insert(key).second)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "FillingStep: INTERPOLATE source column '{}' occurs more than once", key);

            if (!source_position_by_required_column.emplace(name, input_header.getPositionByName(key)).second)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "FillingStep: column '{}' required by the interpolate expression has more than one source", name);
        }

        /// The checks above leave exactly one source for every input.
        ColumnNumbers input_positions;
        input_positions.reserve(actions.getInputs().size());
        for (const auto * input : actions.getInputs())
            input_positions.push_back(source_position_by_required_column.at(input->result_name));

        /// One entry per DAG output, in output order - the pairing `FillingTransform` relies on.
        ColumnNumbers result_positions;
        NameSet result_column_names;
        for (const auto & column : actions.getResultColumns())
        {
            /// `FillingTransform` inserts every output into the header column of its name, so a repeated
            /// output would grow that column once per occurrence and break the row count of the chunk.
            /// The planner never repeats a column in INTERPOLATE.
            if (!result_column_names.insert(column.name).second)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "FillingStep: INTERPOLATE column '{}' occurs more than once", column.name);

            if (!input_header.has(column.name))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "FillingStep: INTERPOLATE column '{}' is not present in the input header", column.name);

            /// Each output is `insertFrom`-ed into the header column of the same name, so their types have
            /// to agree; the planner casts the interpolate expression to that column's type for this reason.
            const auto & header_type = input_header.getByName(column.name).type;
            if (!header_type->equals(*column.type))
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "FillingStep: INTERPOLATE column '{}' has type {} in the input header, but the "
                    "interpolate expression produces {}", column.name, header_type->getName(), column.type->getName());

            result_positions.push_back(input_header.getPositionByName(column.name));
        }

        interpolate_description.emplace(std::move(actions), std::move(input_positions), std::move(result_positions));
    }

    return std::make_unique<FillingStep>(
        ctx.input_headers.front(),
        std::move(sort_description),
        std::move(interpolate_description),
        (flags & 1) != 0);
}

void registerFillingStep(QueryPlanStepRegistry & registry);
void registerFillingStep(QueryPlanStepRegistry & registry)
{
    registry.registerStep("Filling", FillingStep::deserialize);
}
}
