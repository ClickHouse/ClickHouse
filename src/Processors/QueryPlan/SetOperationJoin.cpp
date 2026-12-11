#include <Processors/QueryPlan/SetOperationJoin.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinOperator.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/SortingStep.h>

#include <fmt/format.h>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 query_plan_max_step_description_length;
}

ActionsDAG makeSetOperationArmRenaming(const Block & arm_header, size_t arm)
{
    auto columns = arm_header.getColumnsWithTypeAndName();
    for (size_t i = 0; i < columns.size(); ++i)
    {
        columns[i].name = fmt::format("__set_operation_{}_{}", arm, i);
        columns[i].column = nullptr;
    }

    return ActionsDAG::makeConvertingActions(
        arm_header.getColumnsWithTypeAndName(), columns, ActionsDAG::MatchColumnsMode::Position, nullptr);
}

std::unique_ptr<JoinStepLogical> makeSetOperationJoin(
    JoinSetOperation operation, const SharedHeader & left_header, const SharedHeader & right_header, const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    const bool is_intersect = operation == JoinSetOperation::IntersectDistinct || operation == JoinSetOperation::IntersectAll;
    const size_t num_columns = left_header->columns();

    JoinExpressionActions join_expression_actions(*left_header, *right_header);
    VectorWithMemoryTracking<JoinActionRef> predicates;
    predicates.reserve(num_columns);
    ActionsDAG::NodeRawConstPtrs output_nodes;
    output_nodes.reserve(num_columns);
    for (size_t i = 0; i < num_columns; ++i)
    {
        auto left = join_expression_actions.findNode(left_header->getByPosition(i).name, /*is_input=*/ true);
        auto right = join_expression_actions.findNode(right_header->getByPosition(i).name, /*is_input=*/ true);
        predicates.push_back(JoinActionRef::transform({left, right}, JoinActionRef::AddFunction(JoinConditionOperator::NullSafeEquals)));
        output_nodes.push_back(left.getNode());
    }
    join_expression_actions.getActionsDAG()->getOutputs() = output_nodes;

    /// EXCEPT is LEFT ANTI built on the right arm, so the left arm streams, as in the set-operation step. The optimizer
    /// may swap the sides to RIGHT ANTI when the left arm is the smaller one.
    JoinOperator join_operator(
        is_intersect ? JoinKind::Inner : JoinKind::Left,
        is_intersect ? JoinStrictness::Any : JoinStrictness::Anti,
        JoinLocality::Unspecified,
        std::move(predicates));
    join_operator.set_operation = operation;

    auto join_step = std::make_unique<JoinStepLogical>(
        left_header,
        right_header,
        std::move(join_operator),
        std::move(join_expression_actions),
        std::move(output_nodes),
        JoinSettings(settings, context->getJoinAnalyzeMode()),
        SortingStep::Settings(settings));
    join_step->setStepDescription(toString(operation), settings[Setting::query_plan_max_step_description_length]);
    return join_step;
}

}
