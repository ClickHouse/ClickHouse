#include <Storages/TimeSeries/PrometheusQueryToSQL/addStepInvariantWrapperNodes.h>

#include <Common/checkStackSize.h>
#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Parsers/Prometheus/PrometheusQueryTree.h>

#include <vector>

namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace DB::PrometheusQueryToSQL
{
namespace
{
using NodeType = PrometheusQueryTree::NodeType;
using ResultType = PrometheusQueryTree::ResultType;
using Node = PrometheusQueryTree::Node;

bool isAtModifierUnsafe(std::string_view function_name)
{
    /// No `step` and `range`: `fromFunctionStepRange` computes them from the range of the whole query, so they are the same
    /// at every step.
    static const std::unordered_set<std::string_view> unsafe_functions = {
        "time",
        "predict_linear",
        "timestamp",
        "minute",
        "hour",
        "day_of_week",
        "day_of_month",
        "day_of_year",
        "days_in_month",
        "month",
        "year"};
    return unsafe_functions.contains(function_name);
}

bool isTimestampOfFixedSelector(const PrometheusQueryTree::Function & function)
{
    if ((function.function_name != "timestamp") || (function.getArguments().size() != 1))
        return false;

    const auto * argument = function.getArguments().front();
    if (argument->node_type != NodeType::Offset)
        return false;

    const auto & offset = static_cast<const PrometheusQueryTree::Offset &>(*argument);
    return offset.hasAtModifier() && (offset.getExpression()->node_type == NodeType::InstantSelector);
}

bool isStepInvariant(const Node * node, const VectorWithMemoryTracking<bool> & children)
{
    const auto all_children_step_invariant = [&]()
    {
        for (const auto is_child_step_invariant : children)
        {
            if (!is_child_step_invariant)
                return false;
        }

        return true;
    };

    switch (node->node_type)
    {
        case NodeType::Scalar:
        case NodeType::StringLiteral:
            return true;

        case NodeType::InstantSelector:
        case NodeType::RangeSelector:
        case NodeType::Subquery:
            return false;

        case NodeType::Offset:
            return static_cast<const PrometheusQueryTree::Offset &>(*node).hasAtModifier();

        case NodeType::UnaryOperator:
        case NodeType::BinaryOperator:
            return all_children_step_invariant();

        case NodeType::AggregationOperator:
            /// The parameter doesn't count, as in Prometheus: it's evaluated with the rest of the wrapped subtree at the first step,
            /// so `topk(scalar(k), v @ t)` reads `k` once. The converter checks the arguments later, so there may be none here.
            return !children.empty() && children.back();

        case NodeType::Function:
        {
            const auto & function = static_cast<const PrometheusQueryTree::Function &>(*node);
            return isTimestampOfFixedSelector(function)
                || (!isAtModifierUnsafe(function.function_name) && all_children_step_invariant());
        }

        case NodeType::StepInvariantWrapper:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Step-invariant subtrees are already wrapped");
    }
}

bool visit(PrometheusQueryTree & tree, const Node * node);

VectorWithMemoryTracking<bool> visitChildren(PrometheusQueryTree & tree, const Node * node)
{
    VectorWithMemoryTracking<bool> result;
    result.reserve(node->children.size());

    for (const auto * child : node->children)
    {
        result.emplace_back(visit(tree, child));
    }

    return result;
}

void addStepInvariantWrapperNodeImpl(PrometheusQueryTree & tree, const Node * child_node)
{
    tree.addStepInvariantWrapper(child_node);
}

bool canBeWrapped(const Node * node)
{
    /// A literal is already a constant, and a range vector is read by its function, which handles the frozen window itself.
    const bool is_literal = (node->node_type == NodeType::Scalar) || (node->node_type == NodeType::StringLiteral);

    return !is_literal && (node->result_type != ResultType::RANGE_VECTOR);
}

bool visit(PrometheusQueryTree & tree, const Node * node)
{
    checkStackSize();

    const auto is_child_step_invariant = visitChildren(tree, node);

    const bool is_step_invariant = isStepInvariant(node, is_child_step_invariant);
    if (!is_step_invariant)
    {
        for (size_t i = 0; i < node->children.size(); ++i)
        {
            const auto * child = node->children[i];
            if (is_child_step_invariant[i] && canBeWrapped(child))
            {
                addStepInvariantWrapperNodeImpl(tree, child);
            }
        }
    }

    return is_step_invariant;
}
}

void addStepInvariantWrapperNodes(PrometheusQueryTree & promql_tree)
{
    const auto * root = promql_tree.getRoot();
    if (!root)
        return;

    const auto is_root_step_invariant = visit(promql_tree, root);

    if (is_root_step_invariant && canBeWrapped(root))
        addStepInvariantWrapperNodeImpl(promql_tree, root);
}
}
