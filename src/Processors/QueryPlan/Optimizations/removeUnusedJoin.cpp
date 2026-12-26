#include <Processors/QueryPlan/Optimizations/Optimizations.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>

#include <Columns/ColumnConst.h>
#include <Common/typeid_cast.h>
#include <Core/Joins.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/indexHint.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/JoinUtils.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/JoinStepLogical.h>

#include <optional>

namespace DB::QueryPlanOptimizations
{

namespace
{

/// Whether the join outputs every row of the side it preserves exactly once, whatever the other side holds.
bool outputsPreservedRowsOnce(const JoinStepLogical & join, const QueryPlan::Node & other_node, JoinTableSide other_side)
{
    const auto & join_operator = join.getJoinOperator();

    /// A filter applied after the join drops rows.
    if (!join_operator.residual_filter.empty())
        return false;

    switch (join_operator.strictness)
    {
        case JoinStrictness::Any:
            return true;
        /// The old `ANY` keeps one row of the right side per key, so it preserves the left rows only.
        case JoinStrictness::RightAny:
            return other_side == JoinTableSide::Right;
        case JoinStrictness::All:
            return matchesAtMostOneRow(join, other_node, other_side);
        /// `ASOF` takes one row as well, but its condition is validated only when the join is built.
        default:
            return false;
    }
}

/// Whether the types of the operands of a key equality are rejected when the join is built,
/// see `predicateOperandsToCommonType`.
bool hasIncomparableKeys(const JoinStepLogical & join)
{
    const auto & join_settings = join.getJoinSettings();

    /// `InequalityJoin` evaluates the equalities as a filter.
    if (isInequalityJoinPreferred(join.getJoinOperator(), join_settings))
        return false;

    /// No value if none of the conditions is a key.
    const auto has_incomparable = [&](const VectorWithMemoryTracking<JoinActionRef> & conditions) -> std::optional<bool>
    {
        std::optional<bool> result;
        for (const auto & condition : conditions)
        {
            const auto [op, lhs, rhs] = condition.asBinaryPredicate();
            if (op != JoinConditionOperator::Equals && op != JoinConditionOperator::NullSafeEquals)
                continue;
            if (!(lhs.fromLeft() && rhs.fromRight()) && !(lhs.fromRight() && rhs.fromLeft()))
                continue;

            const auto lhs_type = lhs.getType();
            const auto rhs_type = rhs.getType();
            if (!join_settings.allow_dynamic_type_in_join_keys && (hasDynamicType(lhs_type) || hasDynamicType(rhs_type)))
                return true;
            if (!lhs_type->equals(*rhs_type) && !tryGetLeastSupertype(DataTypes{lhs_type, rhs_type})
                && (op == JoinConditionOperator::NullSafeEquals || !JoinCommon::tryGetCommonSubtypeForJoinKeys(lhs_type, rhs_type)))
                return true;
            result = false;
        }
        return result;
    };

    /// `indexHint` is dropped when the join is built.
    auto conditions = join.getJoinOperator().expression;
    std::erase_if(conditions, [](const JoinActionRef & condition)
    {
        const auto * node = condition.getNode();
        return node->type == ActionsDAG::ActionType::FUNCTION && FunctionIndexHint::tryGet(node->function_base);
    });

    if (const auto incomparable = has_incomparable(conditions))
        return *incomparable;

    if (conditions.size() != 1 || !conditions.front().isFunction(JoinConditionOperator::Or))
        return false;

    /// Each disjunct has keys of its own. If one has none, the join is not executed by keys.
    for (const auto & disjunct : conditions.front().getArguments())
    {
        const auto incomparable = has_incomparable(
            disjunct.isFunction(JoinConditionOperator::And) ? disjunct.getArguments() : VectorWithMemoryTracking<JoinActionRef>{disjunct});
        if (!incomparable)
            return false;
        if (*incomparable)
            return true;
    }
    return false;
}

}

size_t tryRemoveUnusedJoin(QueryPlan::Node * node, QueryPlan::Nodes & /*nodes*/, const Optimization::ExtraSettings & /*settings*/)
{
    const auto * join = typeid_cast<const JoinStepLogical *>(node->step.get());
    if (!join || node->children.size() != 2)
        return 0;

    /// Decorrelation relies on the structure of the join, and `arrayJoin` in the condition is rejected when the join is built.
    if (join->hasCorrelatedExpressions() || join->getActionsDAG().hasArrayJoin())
        return 0;

    const auto kind = join->getJoinOperator().kind;
    if (!isLeftOrRight(kind))
        return 0;

    const auto preserved_side = isLeft(kind) ? JoinTableSide::Left : JoinTableSide::Right;
    const auto other_side = isLeft(kind) ? JoinTableSide::Right : JoinTableSide::Left;
    auto & preserved_node = *node->children[JoinStepLogical::getInputIndex(preserved_side)];
    auto & other_node = *node->children[JoinStepLogical::getInputIndex(other_side)];

    const auto output_actions = join->getOutputActions();
    for (const auto & output : output_actions)
        if (output.getSourceRelations().test(JoinStepLogical::getInputIndex(other_side)))
            return 0;

    if (!outputsPreservedRowsOnce(*join, other_node, other_side))
        return 0;

    /// The join builds its totals row from the totals of both inputs, and a prepared storage is validated
    /// against the kind and strictness of the join only when the join is built.
    /// The producers of an exchange wait for the other side to read it.
    if (canProduceTotals(other_node) || isPreparedJoinStorage(*node->children.back()) || readsExchange(other_node))
        return 0;

    /// Building the join reports the error.
    if (hasIncomparableKeys(*join))
        return 0;

    /// What the join outputs is computed from the preserved side alone, so an expression over it does the same.
    auto actions = JoinExpressionActions::getSubDAG(output_actions);
    actions.appendInputsForUnusedColumns(*preserved_node.step->getOutputHeader());

    /// The join materializes its constants when it outputs a dummy column.
    const auto & join_header = *join->getOutputHeader();
    auto & outputs = actions.getOutputs();
    for (size_t position = 0; position < outputs.size(); ++position)
        if (outputs[position]->column && isColumnConst(*outputs[position]->column)
            && !isColumnConst(*join_header.getByPosition(position).column))
            outputs[position] = &actions.materializeNode(*outputs[position]);

    auto expression_step = std::make_unique<ExpressionStep>(preserved_node.step->getOutputHeader(), std::move(actions));
    expression_step->setStepDescription("Output of removed JOIN");

    node->step = std::move(expression_step);
    node->children = {&preserved_node};
    return 1;
}

}
