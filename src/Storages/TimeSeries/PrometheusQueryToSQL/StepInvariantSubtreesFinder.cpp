#include <Storages/TimeSeries/PrometheusQueryToSQL/StepInvariantSubtreesFinder.h>

#include <Common/checkStackSize.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Parsers/Prometheus/PrometheusQueryTree.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/tryGetInstantSelector.h>

#include <algorithm>

namespace DB::PrometheusQueryToSQL
{
namespace
{
/// Whether a call of `function_name` can vary with the evaluation time even if all its arguments are step-invariant, e.g.
/// `time` or `predict_linear`.
bool isAtModifierUnsafe(std::string_view function_name)
{
    /// No query context functions (`step`, `range`, `start`, `end`): `fromQueryContextFunction` computes them from the range
    /// of the whole query, so they are the same at every step.
    static constexpr std::string_view unsafe_functions[] = {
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
        "year",
    };
    return std::ranges::contains(unsafe_functions, function_name);
}

/// Whether `function` is `timestamp` of a step-invariant instant selector, e.g. `timestamp(x @ 100)`, but not
/// `timestamp(abs(x @ 100))`.
bool isTimestampOfFixedSelector(
    const PrometheusQueryTree::Function & function, const VectorWithMemoryTracking<bool> & is_child_step_invariant)
{
    if ((function.function_name != "timestamp") || (function.getArguments().size() != 1))
        return false;

    /// `applyFunctionTimestamp` returns the samples' own timestamps only for an argument that `tryGetInstantSelector` accepts.
    return is_child_step_invariant.front() && tryGetInstantSelector(function.getArguments().front());
}

/// Whether `node` is step-invariant, given whether each of its children is.
bool isStepInvariant(const Node * node, const VectorWithMemoryTracking<bool> & is_child_step_invariant)
{
    const auto all_children_step_invariant = [&]()
    {
        for (const auto is_step_invariant : is_child_step_invariant)
        {
            if (!is_step_invariant)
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
            /// Their window ends at the evaluation time and moves with it, even for a subquery of a step-invariant expression.
            return false;

        case NodeType::Offset:
            /// A fixed @ gives the child the same evaluation time at every step, and an offset only shifts the evaluation time,
            /// which a step-invariant child doesn't depend on.
            return static_cast<const PrometheusQueryTree::Offset &>(*node).hasAtModifier() || all_children_step_invariant();

        case NodeType::UnaryOperator:
        case NodeType::BinaryOperator:
            return all_children_step_invariant();

        case NodeType::AggregationOperator:
            /// The parameter doesn't count, as in Prometheus: it's evaluated with the rest of the step-invariant subtree at the first
            /// step, so `topk(scalar(k), v @ t)` reads `k` once. The converter checks the arguments later, so there may be none here.
            /// The vector argument is the last one for every valid query.
            return !is_child_step_invariant.empty() && is_child_step_invariant.back();

        case NodeType::Function:
        {
            const auto & function = static_cast<const PrometheusQueryTree::Function &>(*node);
            /// `timestamp` is unsafe because a computed vector carries the evaluation time as its timestamp, but a selector's
            /// samples keep their own, and with a fixed @ they are the same samples at every step.
            return isTimestampOfFixedSelector(function, is_child_step_invariant)
                || (!isAtModifierUnsafe(function.function_name) && all_children_step_invariant());
        }
    }
}

/// Whether the result of a step-invariant `node` can be evaluated once and repeated, so `node` can be a root.
bool canBeRepeated(const Node * node)
{
    /// A literal is already a constant, and a range vector is read by its function, which handles the frozen window itself.
    const bool is_literal = (node->node_type == NodeType::Scalar) || (node->node_type == NodeType::StringLiteral);

    return !is_literal && (node->result_type != ResultType::RANGE_VECTOR);
}

}

StepInvariantSubtreesFinder::StepInvariantSubtreesFinder(const PrometheusQueryTree & promql_tree)
{
    const auto * root = promql_tree.getRoot();
    if (!root)
        return;

    const auto is_root_step_invariant = visit(root);

    if (is_root_step_invariant && canBeRepeated(root))
        step_invariant_roots.emplace(root);
}

bool StepInvariantSubtreesFinder::visit(const Node * node)
{
    checkStackSize();

    const auto is_child_step_invariant = visitChildren(node);

    const bool is_step_invariant = isStepInvariant(node, is_child_step_invariant);
    if (is_step_invariant && node->node_type == NodeType::AggregationOperator)
    {
        /// The parameter is read at the first step of the converted range, so a non-step-invariant parameter makes the
        /// aggregation's value depend on that step and on the bounds of a chunk the query is split into.
        for (size_t i = 0; i + 1 < node->children.size(); ++i)
        {
            if (!is_child_step_invariant[i])
            {
                has_step_invariant_aggregation_with_varying_parameter = true;
                break;
            }
        }
    }
    if (!is_step_invariant)
    {
        for (size_t i = 0; i < node->children.size(); ++i)
        {
            const auto * child = node->children[i];
            if (is_child_step_invariant[i] && canBeRepeated(child))
            {
                step_invariant_roots.emplace(child);
            }
        }
    }

    return is_step_invariant;
}

VectorWithMemoryTracking<bool> StepInvariantSubtreesFinder::visitChildren(const Node * node)
{
    VectorWithMemoryTracking<bool> result;
    result.reserve(node->children.size());

    for (const auto * child : node->children)
    {
        result.emplace_back(visit(child));
    }

    return result;
}
}
