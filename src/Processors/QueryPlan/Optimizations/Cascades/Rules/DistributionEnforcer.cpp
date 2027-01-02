#include <DataTypes/DataTypeFactory.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Rule.h>
#include <Processors/QueryPlan/Optimizations/Cascades/RuleUtils.h>
#include <Common/logger_useful.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Group.h>
#include <Processors/QueryPlan/Optimizations/Cascades/GroupExpression.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Memo.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Properties.h>
#include <Processors/QueryPlan/ShuffleExchangeStep.h>
#include <Processors/QueryPlan/BroadcastExchangeStep.h>
#include <Processors/QueryPlan/GatherExchangeStep.h>
#include <Processors/QueryPlan/ScatterExchangeStep.h>
#include <Common/Exception.h>
#include <memory>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

/// Produces self-referential enforcer expressions that bridge distribution gaps.
/// Each enforcer expression lives in the same group as the source expression; its
/// single input points back to the same group with normalized properties (node_count,
/// is_replicated, and sorting where needed) as the requirement - this lets the optimizer
/// pick the cheapest source with that distribution shape.  The optimizer recursively
/// satisfies this self-referential input through the normal task mechanism, enabling
/// natural enforcer composition (e.g. a sort and a gather compose into gather-then-sort,
/// see `SortingEnforcer`, without
/// bundling steps).
class DistributionEnforcer : public IOptimizationRule
{
public:
    [[nodiscard]] String getName() const override { return "DistributionEnforcer"; }
    [[nodiscard]] bool checkPattern(GroupExpressionPtr expression, const ExpressionProperties & required_properties, const Memo & memo) const override;
    [[nodiscard]] Promise getPromise() const override { return 1000; }
    [[nodiscard]] bool isTransformation() const override { return false; }

    class EnforcerEnumerator;

protected:
    GroupExpressions applyImpl(GroupExpressionPtr expression, const ExpressionProperties & required_properties, Memo & memo) const override;
};

/// Emits the exchange enforcers that can bridge one distribution gap, one method per
/// exchange kind. `addEnforcer` centralizes the construction of the self-referential
/// enforcer expression: it lives in the source group, its single input points back to
/// the same group with a relaxed requirement, the output distribution is the required
/// one, and the expression records the required properties that it was made for.
class DistributionEnforcer::EnforcerEnumerator
{
public:
    EnforcerEnumerator(
        const DistributionEnforcer & rule_,
        GroupExpressionPtr expression_,
        const ExpressionProperties & required_properties_,
        Memo & memo_,
        GroupExpressions & result_)
        : rule(rule_)
        , expression(std::move(expression_))
        , input_header(expression->getQueryPlanStep()->getOutputHeader())
        , required_properties(required_properties_)
        , memo(memo_)
        , result(result_)
    {
    }

    void addBroadcast();
    void addRoundRobinScatter();
    void addGather();
    void addSortedGather();
    void addKeyedShuffle();

private:
    void addEnforcer(
        QueryPlanStepPtr step,
        ExpressionProperties input_required,
        SortDescription output_sorting = {},
        StreamLayout output_layout = StreamLayout::Unknown,
        bool output_buckets_in_order = false);
    /// Input requirement matching the source expression's own distribution: the exchange
    /// consumes the stream where it already is.
    [[nodiscard]] ExpressionProperties inputAtSourceDistribution() const;

    const DistributionEnforcer & rule;
    GroupExpressionPtr expression;
    const SharedHeader & input_header;
    const ExpressionProperties & required_properties;
    Memo & memo;
    GroupExpressions & result;
};

bool DistributionEnforcer::checkPattern(GroupExpressionPtr expression, const ExpressionProperties & required_properties, const Memo & /*memo*/) const
{
    return !required_properties.distribution.without_enforcer
        && !ExpressionProperties::isDistributionSatisfiedBy(required_properties.distribution, expression->properties.distribution);
}

ExpressionProperties DistributionEnforcer::EnforcerEnumerator::inputAtSourceDistribution() const
{
    ExpressionProperties input_required;
    input_required.distribution.node_count = expression->properties.distribution.node_count;
    input_required.distribution.is_replicated = expression->properties.distribution.is_replicated;
    return input_required;
}

void DistributionEnforcer::EnforcerEnumerator::addEnforcer(
    QueryPlanStepPtr step,
    ExpressionProperties input_required,
    SortDescription output_sorting,
    StreamLayout output_layout,
    bool output_buckets_in_order)
{
    /// An exchange that does not keep a required order of the aggregation buckets cannot answer the
    /// requirement, and no other enforcer adds this order above it.
    if (required_properties.aggregation_buckets_in_order && !output_buckets_in_order)
        return;

    ExpressionProperties output_properties;
    output_properties.distribution = required_properties.distribution;
    output_properties.sorting = std::move(output_sorting);
    output_properties.stream_layout = output_layout;
    output_properties.aggregation_buckets_in_order = output_buckets_in_order;
    auto enforcer_expr = makeEnforcerExpression(
        expression, std::move(step), std::move(input_required), std::move(output_properties), required_properties);

    rule.addPhysicalToMemo(enforcer_expr, required_properties, memo, result);
}

/// BroadcastExchangeStep only supports single-source input (1->N).
/// The input always requires {1 node}; the optimizer will recursively
/// create a GatherExchange to satisfy this when the source has multiple nodes.
void DistributionEnforcer::EnforcerEnumerator::addBroadcast()
{
    ExpressionProperties input_required;
    input_required.distribution.node_count = 1;

    /// Each receiving node gets one stream from the single source.
    addEnforcer(
        std::make_unique<BroadcastExchangeStep>(input_header, required_properties.distribution.node_count),
        std::move(input_required),
        /*output_sorting=*/{},
        StreamLayout::Single);
}

/// Column-less scatter: rows go round-robin, any node may get any row. Like the
/// broadcast, the input always requires {1 node}; a multi-node source composes
/// through a gather.
void DistributionEnforcer::EnforcerEnumerator::addRoundRobinScatter()
{
    ExpressionProperties input_required;
    input_required.distribution.node_count = 1;

    /// Each receiving node gets one stream from the single source.
    addEnforcer(
        std::make_unique<ScatterExchangeStep>(input_header, Names{}, required_properties.distribution.node_count),
        std::move(input_required),
        /*output_sorting=*/{},
        StreamLayout::Single);
}

/// Regular gather: N nodes -> 1 node, sorting NOT preserved.
/// The receiver keeps the stream of every sender apart, so a required order of the aggregation buckets
/// stays when the senders have it.
void DistributionEnforcer::EnforcerEnumerator::addGather()
{
    ExpressionProperties input_required = inputAtSourceDistribution();
    const bool keeps_bucket_order
        = required_properties.aggregation_buckets_in_order && expression->properties.aggregation_buckets_in_order;
    input_required.aggregation_buckets_in_order = keeps_bucket_order;

    addEnforcer(
        std::make_unique<GatherExchangeStep>(input_header, expression->properties.distribution.node_count),
        std::move(input_required),
        /*output_sorting=*/{},
        StreamLayout::Unknown,
        keeps_bucket_order);
}

/// Sorted-merge gather: N nodes -> 1 node, sorting PRESERVED.
/// Only produced when the source expression already has sorting, so that
/// sort-per-node followed by this sorted gather keeps the result sorted.
void DistributionEnforcer::EnforcerEnumerator::addSortedGather()
{
    ExpressionProperties input_required = inputAtSourceDistribution();
    input_required.sorting = expression->properties.sorting;
    /// The per-node sort of a window stays a window sort, otherwise a plain sort by the same columns could be built for it.
    input_required.sorting_for_window = expression->properties.sorting_for_window;

    /// The sorted merge combines the sources into one stream.
    addEnforcer(
        std::make_unique<GatherExchangeStep>(
            input_header,
            expression->properties.distribution.node_count,
            expression->properties.sorting),
        std::move(input_required),
        expression->properties.sorting,
        StreamLayout::Single);
}

/// Keyed shuffle: repartition by the required columns, as a 1->N scatter when the source
/// is on one node and an N->M shuffle otherwise.
void DistributionEnforcer::EnforcerEnumerator::addKeyedShuffle()
{
    if (required_properties.distribution.is_replicated)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot enforce replicated distribution with specific columns");

    /// Shuffling a replicated source hashes every node's full copy, multiplying the output by
    /// the replica count. Do not emit this invalid plan; the keyed requirement is satisfied
    /// from a non-replicated implementation of the same group instead.
    if (expression->properties.distribution.is_replicated && expression->properties.distribution.node_count > 1)
    {
        LOG_TEST(getLogger("DistributionEnforcer"), "No shuffle from replicated '{}': it would multiply rows by the replica count",
            expression->getName());
        return;
    }

    Names shuffle_columns;
    for (const auto & distribution_column : required_properties.distribution.columns)
    {
        /// Pick the equivalent name that is present in the input header: the shuffle step
        /// resolves the column by name, so a dropped equivalent would fail at execution.
        String chosen_column;
        for (const auto & equivalent_name : distribution_column)
        {
            if (input_header->has(equivalent_name))
            {
                chosen_column = equivalent_name;
                break;
            }
        }
        /// None of the equivalents survive in the input: this shuffle cannot be built.
        if (chosen_column.empty())
        {
            LOG_TEST(getLogger("DistributionEnforcer"), "No shuffle for '{}': no equivalent of a required distribution column is in the input header",
                expression->getName());
            return;
        }
        shuffle_columns.push_back(chosen_column);
    }

    /// Cast keys before hashing when the requirement pins hash types (mismatched
    /// join key types), so both sides of the join hash into the same buckets.
    DataTypes hash_cast_types;
    if (!required_properties.distribution.hash_type_names.empty())
    {
        const auto & type_factory = DataTypeFactory::instance();
        for (const auto & type_name : required_properties.distribution.hash_type_names)
            hash_cast_types.push_back(type_factory.get(type_name));
    }

    const bool is_scatter = expression->properties.distribution.node_count == 1;
    QueryPlanStepPtr exchange_step =
        is_scatter
        ? QueryPlanStepPtr(std::make_unique<ScatterExchangeStep>(
            input_header,
            std::move(shuffle_columns),
            required_properties.distribution.node_count,
            std::move(hash_cast_types)))
        : QueryPlanStepPtr(std::make_unique<ShuffleExchangeStep>(
            input_header,
            std::move(shuffle_columns),
            expression->properties.distribution.node_count,
            required_properties.distribution.node_count,
            std::move(hash_cast_types)));

    /// Shuffle/scatter destroys sorting. A scatter gives each receiving node one stream from
    /// the single source; a shuffle gives it one unrelated stream per sending node.
    addEnforcer(
        std::move(exchange_step),
        inputAtSourceDistribution(),
        /*output_sorting=*/{},
        is_scatter ? StreamLayout::Single : StreamLayout::Unknown);
}

GroupExpressions DistributionEnforcer::applyImpl(GroupExpressionPtr expression, const ExpressionProperties & required_properties, Memo & memo) const
{
    GroupExpressions result;
    EnforcerEnumerator enforcers(*this, expression, required_properties, memo, result);

    if (required_properties.distribution.columns.empty())
    {
        if (required_properties.distribution.is_replicated)
        {
            enforcers.addBroadcast();
        }
        else if (required_properties.distribution.node_count > 1)
        {
            enforcers.addRoundRobinScatter();
        }
        else if (required_properties.distribution.node_count == 1
                 && expression->properties.distribution.node_count > 1
                 && !expression->properties.distribution.is_replicated)
        {
            enforcers.addGather();

            if (!expression->properties.sorting.empty())
                enforcers.addSortedGather();
        }
    }
    else if (!required_properties.distribution.layout_function)
    {
        enforcers.addKeyedShuffle();
    }
    /// Otherwise the rows must be divided by a function that a table stores. An exchange hashes with its
    /// own function and cannot deliver that, so there is no enforcer: only a read can satisfy the requirement.

    return result;
}

OptimizationRulePtr createDistributionEnforcer() { return std::make_shared<DistributionEnforcer>(); }

}
