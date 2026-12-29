#include <Processors/QueryPlan/Optimizations/Cascades/Rule.h>
#include <Processors/QueryPlan/Optimizations/Cascades/GroupExpression.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Memo.h>
#include <Processors/QueryPlan/Optimizations/Cascades/RuleUtils.h>
#include <Processors/QueryPlan/ReadFromCommonBufferStep.h>
#include <Processors/QueryPlan/SaveSubqueryResultToBufferStep.h>
#include <Common/typeid_cast.h>

namespace DB
{

/// Implements the writer and the reader of the result of a common subplan (`SaveSubqueryResultToBufferStep`,
/// `ReadFromCommonBufferStep`), which a distributed plan replaces with a `Persisted` exchange.
///
/// The writer and the reader have one fixed output: the result split into the same number of exchange buckets,
/// with no keys, no order and no copies, whatever the parent requires. An exchange above gives a parent what it
/// needs. So the reader never depends on how the writer got its rows.
/// The writer requires an input that is not replicated, so that it writes each row once. The node count of the
/// input is a cost choice: one node, or the whole cluster.
class CommonBufferImplementation : public IOptimizationRule
{
public:
    [[nodiscard]] String getName() const override { return "CommonBuffer"; }

    [[nodiscard]] bool checkPattern(GroupExpressionPtr expression, const ExpressionProperties & /*required_properties*/, const Memo & /*memo*/) const override
    {
        const auto * step = expression->getQueryPlanStep();
        return typeid_cast<const SaveSubqueryResultToBufferStep *>(step) || typeid_cast<const ReadFromCommonBufferStep *>(step);
    }

    [[nodiscard]] Promise getPromise() const override { return 1; }
    [[nodiscard]] bool isTransformation() const override { return false; }

protected:
    GroupExpressions applyImpl(GroupExpressionPtr expression, const ExpressionProperties & required_properties, Memo & memo) const override
    {
        const size_t cluster_node_count = std::max<size_t>(1, memo.getContext().cluster_node_count);
        GroupExpressions result;

        ExpressionProperties output_properties;
        output_properties.distribution.node_count = cluster_node_count;

        const auto * writer = typeid_cast<const SaveSubqueryResultToBufferStep *>(expression->getQueryPlanStep());
        if (!writer)
        {
            auto implementation_expression = std::make_shared<GroupExpression>(*expression);
            implementation_expression->properties = output_properties;
            addPhysicalToMemo(implementation_expression, required_properties, memo, result);
            return result;
        }

        chassert(expression->inputs.size() == 1);

        VectorWithMemoryTracking<size_t> input_node_counts = {1};
        for (size_t node_count : getCandidateNodeCounts(cluster_node_count))
            input_node_counts.push_back(node_count);

        for (size_t input_node_count : input_node_counts)
        {
            auto implementation_expression = std::make_shared<GroupExpression>(*expression);
            implementation_expression->plan_step = writer->cloneForExchange(cluster_node_count);

            auto & input_properties = implementation_expression->inputs[0].required_properties;
            input_properties = {};
            input_properties.distribution.node_count = input_node_count;

            implementation_expression->properties = output_properties;
            addPhysicalToMemo(implementation_expression, required_properties, memo, result);
        }
        return result;
    }
};

OptimizationRulePtr createCommonBufferImplementation() { return std::make_shared<CommonBufferImplementation>(); }

}
