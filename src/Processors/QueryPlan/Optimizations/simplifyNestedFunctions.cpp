#include <Columns/ColumnConst.h>
#include <Common/SipHash.h>
#include <DataTypes/Utils.h>
#include <Functions/IFunction.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/Optimizations.h>

#include <algorithm>
#include <utility>

namespace DB::QueryPlanOptimizations
{

namespace
{

UInt128 getFunctionStateHash(const IFunctionBase & function)
{
    SipHash hash;
    function.updateHash(hash);
    return hash.get128();
}

bool isSameConstant(const ActionsDAG::Node & lhs, const ActionsDAG::Node & rhs)
{
    return lhs.column && rhs.column && isSameTypeWithTimeZones(*lhs.result_type, *rhs.result_type)
        && isSameValue(*lhs.column, *lhs.result_type, 0, *rhs.column, *rhs.result_type, 0);
}

bool isSameCallExceptFirstArgument(const ActionsDAG::Node & lhs, const ActionsDAG::Node & rhs)
{
    if (lhs.children.size() != rhs.children.size() || lhs.function_base->getName() != rhs.function_base->getName())
        return false;

    for (size_t i = 1; i < lhs.children.size(); ++i)
        if (!isSameConstant(*lhs.children[i], *rhs.children[i]))
            return false;

    return getFunctionStateHash(*lhs.function_base) == getFunctionStateHash(*rhs.function_base);
}

/// For `f(f(x))`, returns the node that has the same value: `f(x)` if `f` is idempotent, `x` if `f` is an involution.
const ActionsDAG::Node * tryGetSimplified(const ActionsDAG::Node & outer)
{
    if (outer.type != ActionsDAG::ActionType::FUNCTION || outer.column || outer.children.empty())
        return nullptr;

    const auto * inner = outer.children.front()->getWithoutAlias();
    if (inner->type != ActionsDAG::ActionType::FUNCTION || !isSameCallExceptFirstArgument(outer, *inner))
        return nullptr;

    ColumnsWithTypeAndName arguments;
    for (const auto * child : inner->children)
        arguments.emplace_back(child->column, child->result_type, child->result_name);

    const auto can_replace_outer = [&](const ActionsDAG::Node & node)
    {
        return !node.column && isSameTypeWithTimeZones(*node.result_type, *outer.result_type);
    };

    if (can_replace_outer(*inner->children.front()) && inner->function_base->isInvolution(arguments))
        return inner->children.front();

    if (can_replace_outer(*inner) && inner->function_base->isIdempotent(arguments))
        return inner;

    return nullptr;
}

}

size_t trySimplifyNestedFunctions(QueryPlan::Node * node, QueryPlan::Nodes &, const Optimization::ExtraSettings &)
{
    auto * expression = typeid_cast<ExpressionStep *>(node->step.get());
    auto * filter = typeid_cast<FilterStep *>(node->step.get());
    if (!expression && !filter)
        return 0;

    const auto & current_dag = expression ? expression->getExpression() : filter->getExpression();
    if (std::ranges::none_of(current_dag.getNodes(), [](const auto & outer) { return tryGetSimplified(outer) != nullptr; }))
        return 0;

    /// The inputs and the order of the outputs stay the same, so the positions stay valid.
    auto actions = expression ? expression->takeExpression() : filter->takeExpression();
    for (const auto & outer : actions.dag.getNodes())
        if (const auto * simplified = tryGetSimplified(outer))
            actions.dag.replaceWithAlias(&outer, *simplified);

    actions.dag.removeUnusedActions(/*allow_remove_inputs=*/ false, /*allow_constant_folding=*/ false);

    auto input_header = node->step->getInputHeaders().front();
    if (expression)
        expression->replaceExpression(std::move(input_header), std::move(actions));
    else
        filter->replaceExpression(std::move(input_header), std::move(actions), filter->getFilterOutput());
    return 1;
}

}
