#include <Common/VectorWithMemoryTracking.h>
#include <optional>
#include <Formats/FormatSettings.h>

#include <Core/Block.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/IDataType.h>
#include <IO/Operators.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/QueryExecutionCounters.h>
#include <Processors/QueryPlan/BoundActions.h>
#include <Processors/QueryPlan/InequalityJoinStep.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Processors/Transforms/ColumnPermuteTransform.h>
#include <Processors/Transforms/InequalityJoinTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/JSONBuilder.h>

#include <fmt/format.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// The executed kind and whether the inputs must be swapped for it, or std::nullopt for
/// a combination InequalityJoin does not execute. The single source of truth for the supported
/// join type matrix.
static std::optional<std::pair<InequalityJoinKind, bool>> toInequalityJoinKind(JoinKind kind, JoinStrictness strictness)
{
    if (strictness == JoinStrictness::All)
    {
        switch (kind)
        {
            case JoinKind::Inner: return {{InequalityJoinKind::Inner, false}};
            case JoinKind::Left: return {{InequalityJoinKind::Left, false}};
            case JoinKind::Right: return {{InequalityJoinKind::Right, false}};
            case JoinKind::Full: return {{InequalityJoinKind::Full, false}};
            default: return {};
        }
    }

    if (strictness == JoinStrictness::Semi || strictness == JoinStrictness::Anti)
    {
        if (kind != JoinKind::Left && kind != JoinKind::Right)
            return {};
        InequalityJoinKind ie_kind = strictness == JoinStrictness::Semi ? InequalityJoinKind::LeftSemi : InequalityJoinKind::LeftAnti;
        return {{ie_kind, kind == JoinKind::Right}};
    }

    return {};
}

bool InequalityJoinStep::isSupportedJoinType(JoinKind kind, JoinStrictness strictness)
{
    return toInequalityJoinKind(kind, strictness).has_value();
}

InequalityJoinStep::InequalityJoinStep(
    const SharedHeader & left_header_,
    const SharedHeader & right_header_,
    InequalityJoinConditions conditions_,
    std::optional<BoundJoinPredicate> residual_,
    JoinKind kind_,
    JoinStrictness strictness_,
    bool inputs_sorted_by_first_key_,
    const SizeLimits & size_limits_,
    size_t max_block_size_,
    size_t max_block_bytes_)
    : bound_headers({left_header_, right_header_})
    , conditions(conditions_)
    , residual(std::move(residual_))
    , query_kind(kind_)
    , query_strictness(strictness_)
    , inputs_sorted_by_first_key(inputs_sorted_by_first_key_)
    , size_limits(size_limits_)
    , max_block_size(max_block_size_)
    , max_block_bytes(max_block_bytes_)
{
    auto ie_kind = toInequalityJoinKind(kind_, strictness_);
    if (!ie_kind)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "InequalityJoin does not support {} {} JOIN", toString(strictness_), toString(kind_));
    kind = ie_kind->first;
    swap_inputs = ie_kind->second;

    updateInputHeaders({left_header_, right_header_});
}

static InequalityJoinConditions reverseInequalityJoinConditions(InequalityJoinConditions conditions)
{
    for (auto & condition : conditions)
    {
        std::swap(condition.left_key_position, condition.right_key_position);
        condition.op = reverseInequalityOperator(condition.op);
    }
    return conditions;
}

/// The concatenation of the input columns: what the join transform itself outputs.
static SharedHeader concatHeaders(const SharedHeaders & headers)
{
    Block result;
    for (const auto & header : headers)
        for (const auto & column : *header)
            result.insert(ColumnWithTypeAndName(column.type->createColumn(), column.type, column.name));
    return std::make_shared<const Block>(std::move(result));
}

QueryPipelineBuilderPtr InequalityJoinStep::updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings &)
{
    if (pipelines.size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "InequalityJoinStep expects two input pipelines, got {}", pipelines.size());

    /// A right-side SEMI/ANTI join is executed as its left-side mirror, and `system.query_log` reports
    /// the join as executed, so report the mirrored kind. Only the side changes, not the strictness.
    const auto executed_kind = swap_inputs ? reverseJoinKind(query_kind) : query_kind;

    QueryExecutionCounters::addExecutedJoin(executed_kind, query_strictness, toString(JoinAlgorithm::INEQUALITY));

    /// The keys and the residual read the columns of the pipelines at the positions of the input headers of the step.
    checkHeaderLayout(pipelines[0]->getHeader(), *input_headers[0], "the left pipeline before InequalityJoinStep");
    checkHeaderLayout(pipelines[1]->getHeader(), *input_headers[1], "the right pipeline before InequalityJoinStep");

    if (swap_inputs)
        std::swap(pipelines[0], pipelines[1]);

    SharedHeaders inputs = {pipelines[0]->getSharedHeader(), pipelines[1]->getSharedHeader()};
    auto executed_conditions = swap_inputs ? reverseInequalityJoinConditions(conditions) : conditions;
    auto executed_residual = swap_inputs && residual ? residual->withSwappedSides() : residual;
    auto joining = std::make_shared<InequalityJoinTransform>(
        kind, executed_conditions, std::move(executed_residual), inputs_sorted_by_first_key, inputs, concatHeaders(inputs),
        size_limits, max_block_size, max_block_bytes);
    auto pipeline = QueryPipelineBuilder::joinPipelinesPaired(std::move(pipelines[0]), std::move(pipelines[1]), std::move(joining), &processors);

    if (swap_inputs)
    {
        /// With swapped inputs the joined stream carries the right table's columns first.
        const size_t num_left = input_headers[0]->columns();
        const size_t num_right = input_headers[1]->columns();
        VectorWithMemoryTracking<size_t> permutation(num_left + num_right);
        for (size_t i = 0; i < num_left; ++i)
            permutation[i] = num_right + i;
        for (size_t i = 0; i < num_right; ++i)
            permutation[num_left + i] = i;
        pipeline->addSimpleTransform([&permutation](const SharedHeader & header)
        {
            return std::make_shared<ColumnPermuteTransform>(header, permutation);
        });
    }

    return pipeline;
}

void InequalityJoinStep::updateOutputHeader()
{
    /// A key is a position only, so a rewrite of an input must keep the layout that the keys were bound to.
    checkHeaderLayout(*input_headers[0], *bound_headers[0], "the left input of InequalityJoinStep");
    checkHeaderLayout(*input_headers[1], *bound_headers[1], "the right input of InequalityJoinStep");

    for (const auto & condition : conditions)
        if (condition.left_key_position >= input_headers[0]->columns() || condition.right_key_position >= input_headers[1]->columns())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "InequalityJoin keys at positions {} and {} are outside the headers [{}] and [{}]",
                condition.left_key_position, condition.right_key_position,
                input_headers[0]->dumpNames(), input_headers[1]->dumpNames());

    if (residual)
        residual->validate(*input_headers[0], *input_headers[1]);

    output_header = concatHeaders(input_headers);
}

String InequalityJoinStep::formatConditions() const
{
    auto format_condition = [&](const InequalityJoinCondition & condition)
    {
        return fmt::format("{} {} {}",
            input_headers[0]->getByPosition(condition.left_key_position).name,
            toString(condition.op),
            input_headers[1]->getByPosition(condition.right_key_position).name);
    };
    return fmt::format("{} AND {}", format_condition(conditions[0]), format_condition(conditions[1]));
}

void InequalityJoinStep::describeActions(FormatSettings & settings) const
{
    settings.out << settings.detail_prefix << "Type: " << toString(kind) << '\n';
    settings.out << settings.detail_prefix << "Conditions: " << formatConditions() << '\n';
    if (residual)
        settings.out << settings.detail_prefix << "Residual filter: " << residual->actions->getSampleBlock().getByPosition(0).name << '\n';
    if (swap_inputs)
        settings.out << settings.detail_prefix << "Swapped: true\n";
}

void InequalityJoinStep::describeActions(JSONBuilder::JSONMap & map) const
{
    map.add("Type", toString(kind));
    map.add("Conditions", formatConditions());
    if (residual)
        map.add("Residual filter", residual->actions->getSampleBlock().getByPosition(0).name);
    if (swap_inputs)
        map.add("Swapped", true);
}

void InequalityJoinStep::describePipeline(FormatSettings & settings) const
{
    IQueryPlanStep::describePipeline(processors, settings);
}

}
