#include <Processors/QueryPlan/Optimizations/Cascades/Rule.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/Cascades/RuleUtils.h>
#include <Processors/QueryPlan/Optimizations/Cascades/DagNameTranslation.h>
#include <Common/logger_useful.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Group.h>
#include <Processors/QueryPlan/Optimizations/Cascades/GroupExpression.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Memo.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Properties.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Processors/QueryPlan/FilterStep.h>
#include <Processors/QueryPlan/Optimizations/Utils.h>
#include <Core/SortDescription.h>
#include <Functions/IFunction.h>
#include <Common/typeid_cast.h>
#include <memory>

namespace DB
{

/// Get the `ActionsDAG` from an `ExpressionStep` or `FilterStep`, or nullptr.
static const ActionsDAG * tryGetActionsDAG(const IQueryPlanStep * step)
{
    if (const auto * expr_step = typeid_cast<const ExpressionStep *>(step))
        return &expr_step->getExpression();
    if (const auto * filter_step = typeid_cast<const FilterStep *>(step))
        return &filter_step->getExpression();
    return nullptr;
}

/// Implementation rule for the steps of `isDistributionPassthroughStep`. Propagates distribution to the
/// input and creates speculative multi-node variants at each candidate node count.
/// Also creates sorted passthrough variants that delegate sorting to the child group,
/// so the sort can be placed below the passthrough step when that is cheaper.
class DistributionPassthrough : public IOptimizationRule
{
public:
    [[nodiscard]] String getName() const override { return "DistributionPassthrough"; }

    [[nodiscard]] bool checkPattern(GroupExpressionPtr expression, const ExpressionProperties & /*required_properties*/, const Memo & /*memo*/) const override
    {
        return isDistributionPassthroughStep(*expression->getQueryPlanStep());
    }

    [[nodiscard]] Promise getPromise() const override { return 1; }
    [[nodiscard]] bool isTransformation() const override { return false; }

protected:
    GroupExpressions applyImpl(GroupExpressionPtr expression, const ExpressionProperties & required_properties, Memo & memo) const override
    {
        GroupExpressions result;

        /// Per-block and non-deterministic functions (`rowNumberInAllBlocks`, `blockNumber`,
        /// `nowInBlock`, `rand`, ...) produce different values when the stream is split across
        /// nodes or recomputed per replica, so such a step runs on a single node only.
        /// The rule-based planner applies the same rule when moving gathers across steps.
        const ActionsDAG * step_dag = tryGetActionsDAG(expression->getQueryPlanStep());
        if (step_dag && QueryPlanOptimizations::dagContainsNonDeterministicFunction(*step_dag))
        {
            DistributionDescription single_node;    /// node_count=1, not replicated (default)
            if (auto implementation_expression = tryCreateAtDistribution(expression, single_node))
                addPhysicalToMemo(implementation_expression, required_properties, memo, result);
            return result;
        }

        /// Implementation at the parent's required distribution. A step whose values differ between servers must not
        /// process the same rows on each node: the nodes share the rows, and a `BroadcastExchange` above replicates the result.
        DistributionDescription distribution = required_properties.distribution;
        if (step_dag && !QueryPlanOptimizations::dagGivesSameValuesOnEachServer(*step_dag))
            distribution.is_replicated = false;
        if (auto implementation_expression = tryCreateAtDistribution(expression, distribution))
            addPhysicalToMemo(implementation_expression, required_properties, memo, result);

        /// Speculative implementations at each candidate node count.
        auto candidates = getCandidateNodeCounts(memo.getContext().cluster_node_count);
        for (size_t candidate : candidates)
        {
            if (candidate == required_properties.distribution.node_count)
                continue;

            DistributionDescription dist;
            dist.node_count = candidate;

            if (auto implementation_expression = tryCreateAtDistribution(expression, dist))
                addPhysicalToMemo(implementation_expression, required_properties, memo, result);
        }

        /// Sorted passthrough: delegate sorting to the child (column names translated
        /// through the DAG).  Competes with unsorted variant + `SortingEnforcer`.
        if (!required_properties.sorting.empty())
        {
            const ActionsDAG * dag = tryGetActionsDAG(expression->getQueryPlanStep());
            SortDescription input_sorting = required_properties.sorting;
            bool can_translate = !dag || translateSortDescription(*dag, input_sorting);

            /// The step keeps rows within their stream, so a required stream layout is also
            /// delegated: the input delivers it and the output claims it. Disjoint columns
            /// that do not map through the DAG degrade to a `Single` demand, which delivers
            /// every layout.
            StreamLayout input_layout = required_properties.stream_layout;
            DistributionColumns input_disjoint_columns = required_properties.stream_disjoint_columns;
            if (input_layout == StreamLayout::Disjoint
                && dag && !translateDistributionColumns(*dag, input_disjoint_columns))
            {
                input_layout = StreamLayout::Single;
                input_disjoint_columns.clear();
            }

            if (can_translate)
            {
                auto create_sorted_variant = [&](const DistributionDescription & input_dist, const DistributionDescription & output_dist)
                {
                    auto sorted_impl = std::make_shared<GroupExpression>(*expression);

                    chassert(sorted_impl->inputs.size() == 1);
                    auto & sorted_input_props = sorted_impl->inputs[0].required_properties;

                    sorted_input_props.distribution = input_dist;
                    sorted_input_props.sorting = input_sorting;
                    /// The sort delegated to the input is still the sort of the window above.
                    sorted_input_props.sorting_for_window = required_properties.sorting_for_window;
                    /// Translation renames columns, so the canonical set order must be rebuilt.
                    if (input_layout == StreamLayout::Disjoint)
                    {
                        sorted_input_props.setDisjointStreams(input_disjoint_columns);
                    }
                    else
                    {
                        sorted_input_props.stream_layout = input_layout;
                        sorted_input_props.stream_disjoint_columns.clear();
                    }

                    sorted_impl->properties.distribution = output_dist;
                    sorted_impl->properties.sorting = required_properties.sorting;
                    sorted_impl->properties.sorting_for_window = required_properties.sorting_for_window;
                    sorted_impl->properties.stream_layout = required_properties.stream_layout;
                    sorted_impl->properties.stream_disjoint_columns = required_properties.stream_disjoint_columns;

                    addPhysicalToMemo(sorted_impl, required_properties, memo, result);
                };

                for (size_t candidate : candidates)
                {
                    DistributionDescription dist;
                    dist.node_count = candidate;
                    create_sorted_variant(dist, dist);
                }

                create_sorted_variant({}, {});

                /// A sorted variant at the full required distribution, with its columns
                /// translated through the step like in `tryCreateAtDistribution`. Without it
                /// a sort below this step could never serve a consumer that requires
                /// distribution by specific columns (e.g. a per-node window): the shuffle and
                /// the sort would always land above this step, even when the input can
                /// deliver both below it.
                if (!required_properties.distribution.columns.empty())
                {
                    DistributionDescription translated = required_properties.distribution;
                    if (!dag || translateDistributionColumns(*dag, translated.columns))
                        create_sorted_variant(translated, required_properties.distribution);
                }
            }
        }

        return result;
    }

private:
    [[nodiscard]] GroupExpressionPtr tryCreateAtDistribution(
        const GroupExpressionPtr & expression,
        const DistributionDescription & distribution) const
    {
        chassert(expression->inputs.size() == 1);

        /// Construction-time sorting conflicts with multi-node distribution: each node would
        /// sort its own partition and the combined stream would interleave.
        if (!expression->inputs[0].required_properties.sorting.empty() && distribution.node_count > 1)
            return nullptr;

        auto implementation_expression = std::make_shared<GroupExpression>(*expression);
        auto & input_props = implementation_expression->inputs[0].required_properties;

        if (input_props.sorting.empty())
        {
            input_props.distribution = distribution;

            /// Translate distribution column names through the step's DAG.
            if (!input_props.distribution.columns.empty())
            {
                const ActionsDAG * dag = tryGetActionsDAG(implementation_expression->plan_step.get());
                if (dag && !translateDistributionColumns(*dag, input_props.distribution.columns))
                {
                    LOG_TEST(getLogger("DistributionPassthrough"), "No passthrough for '{}': a distribution column does not map through the step",
                        implementation_expression->getName());
                    return nullptr;
                }
            }

            implementation_expression->properties.distribution = distribution;
        }

        return implementation_expression;
    }
};


OptimizationRulePtr createDistributionPassthrough() { return std::make_shared<DistributionPassthrough>(); }

}
