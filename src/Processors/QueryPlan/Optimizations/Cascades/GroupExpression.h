#pragma once

#include <Processors/QueryPlan/Optimizations/Cascades/Group.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Statistics.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Properties.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Cost.h>
#include <Processors/QueryPlan/Optimizations/Cascades/ImplementationStrategy.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <base/types.h>
#include <memory>
#include <unordered_set>

namespace DB
{

class IOptimizationRule;
using OptimizationRulePtr = std::shared_ptr<const IOptimizationRule>;

class GroupExpression final
{
public:
    /// Initial creation from the query plan (takes ownership via unique_ptr,
    /// then stored as shared_ptr<const> for sharing across GroupExpressions).
    explicit GroupExpression(QueryPlanStepPtr plan_step_)
        : plan_step(std::move(plan_step_))
    {}

    /// Shallow copy: shares the immutable plan_step, copies only metadata.
    /// Rules that need a different step assign a new one to `plan_step`.
    GroupExpression(const GroupExpression & other_)
        : group_id(other_.group_id)
        , plan_step(other_.plan_step)
        , strategy(other_.strategy)
        , description_suffix(other_.description_suffix)
        , inputs(other_.inputs)
    {}

    [[nodiscard]] String getName() const;
    [[nodiscard]] String getDescription() const;
    [[nodiscard]] const IQueryPlanStep * getQueryPlanStep() const;
    [[nodiscard]] bool isApplied(const IOptimizationRule & rule, const ExpressionProperties & required_properties) const;
    void setApplied(const IOptimizationRule & rule, const ExpressionProperties & required_properties);

    void dump(WriteBuffer & out, const CostConfig & cost_config) const;
    [[nodiscard]] String dump(const CostConfig & cost_config) const;
    [[nodiscard]] size_t fingerprint() const;

    /// Structural identity used to deduplicate physical expressions. Compares the same
    /// components the fingerprint hashes, so a fingerprint hash collision does not
    /// silently drop a distinct alternative.
    [[nodiscard]] bool structurallyEqualTo(const GroupExpression & other) const;

    GroupId group_id = INVALID_GROUP_ID;
    std::shared_ptr<const IQueryPlanStep> plan_step;
    ImplementationStrategyPtr strategy;     /// Implementation strategy (nullptr = logical / default)
    String description_suffix;             /// Extra description set by rules (e.g., "(by col)" for single-key shuffle)

    struct Input
    {
        GroupId group_id = INVALID_GROUP_ID;
        ExpressionProperties required_properties;
    };

    VectorWithMemoryTracking<Input> inputs;

    ExpressionProperties properties;

    /// For an enforcer: the required properties that enforcer rules made it for. Empty for other
    /// expressions. An enforcer is an answer only to these required properties and to required
    /// properties equal to its own (see `answers`).
    VectorWithMemoryTracking<ExpressionProperties> enforced_for;

    [[nodiscard]] bool isEnforcer() const { return !enforced_for.empty(); }

    /// Whether the group can use this expression as an implementation for `required_properties`.
    /// The properties of the expression must satisfy them. An enforcer adds an operator to get
    /// some properties, so it also satisfies weaker required properties, among them the ones of
    /// its own input in the same group. It is not an answer to those: the plan below it is.
    [[nodiscard]] bool answers(const ExpressionProperties & required_properties) const;

    UnorderedSetWithMemoryTracking<RulePropertiesKey, RulePropertiesKeyHash> applied_rules;

    std::optional<ExpressionCost> cost;

    /// Physical output row count when it differs from the group's logical statistics: a partial
    /// top-N emits up to L rows on each of its nodes while the group stats are trimmed to L.
    /// Set during costing (statistics are derived by then); parents price exchanges on it.
    std::optional<Float64> physical_output_rows;

    /// The part of the output rows on the node with the most rows, when a table read divided them by partition
    /// value: 1/N for equal partitions, up to 1 if one node has all rows. Not set when an exchange or a read
    /// that balances its nodes divided the rows. Set during costing; the operators above the read have the
    /// same uneven rows until the next exchange, so parents compute their parallelism from it.
    std::optional<Float64> largest_node_share;
};

using GroupExpressionPtr = std::shared_ptr<GroupExpression>;
using GroupExpressions = VectorWithMemoryTracking<GroupExpressionPtr>;

}
