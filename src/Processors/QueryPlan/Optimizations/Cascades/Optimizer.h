#pragma once

#include <Processors/QueryPlan/Optimizations/Cascades/Cost.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Group.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Memo.h>
#include <Processors/QueryPlan/Optimizations/Cascades/PlanChoices.h>
#include <Processors/QueryPlan/Optimizations/Cascades/StatisticsBundle.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Properties.h>
#include <Processors/QueryPlan/Optimizations/Cascades/StatisticsDerivation.h>
#include <Processors/QueryPlan/Optimizations/Cascades/Task.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Common/Logger.h>
#include <stack>
#include <utility>
#include <Common/StackWithMemoryTracking.h>

namespace DB
{

struct QueryPlanOptimizationSettings;

class CascadesOptimizer
{
public:
    CascadesOptimizer(QueryPlan & query_plan_, const QueryPlanOptimizationSettings & optimization_settings_);

    /// Runs the search and replaces the plan with the best alternative. Single use: the memo,
    /// the task stack and the best-plan state belong to this run, so a second call throws.
    void optimize();

    std::pair<GroupId, ExpressionProperties> addGroup(QueryPlan::Node & node);
    void pushTask(OptimizationTaskPtr task);
    GroupPtr getGroup(GroupId group_id);

    void deriveStatistics(GroupId group_id);

    /// Costs the expression (local operator cost plus inputs' best subtree costs), stores the cost
    /// on it and offers it to the group as a best-implementation candidate. Statistics must be
    /// derived first. An expression with an input that has no implementation gets no cost.
    void costAndUpdateBest(GroupExpressionPtr expression);

    /// Fast-path costing: if all inputs already have best implementations,
    /// compute the expression's cost directly and update the group's best plan.
    /// Returns true if the expression was handled (all inputs ready), false otherwise.
    bool tryUpdateBestPlanDirectly(GroupExpressionPtr expression);

    /// Cost the expression now when every input already has a best implementation (avoids the
    /// whole `OptimizeInputsTask` chain), otherwise schedule input optimization.
    void scheduleCosting(GroupExpressionPtr expression);

    /// Makes the exchanges and sorts that give `required_properties` to the group from its implementations with
    /// `source_properties`, after it makes those implementations. The search applies the enforcer rules for a key
    /// once, to the implementations that the group has at that time, so the memo can lack an exchange that is correct.
    void enforceOverSource(GroupId group_id, const ExpressionProperties & required_properties, const ExpressionProperties & source_properties);

    LoggerPtr log = getLogger("CascadesOptimizer");

    [[nodiscard]] const VectorWithMemoryTracking<OptimizationRulePtr> & getTransformationRules() const { return transformation_rules; }
    [[nodiscard]] const VectorWithMemoryTracking<OptimizationRulePtr> & getImplementationRules() const { return implementation_rules; }
    [[nodiscard]] const VectorWithMemoryTracking<OptimizationRulePtr> & getEnforcerRules() const { return enforcer_rules; }

    Memo & getMemo() { return memo; }
    [[nodiscard]] const Memo & getMemo() const { return memo; }

private:
    void addRule(OptimizationRulePtr rule);
    void addEnforcerRule(OptimizationRulePtr rule);

    /// Runs the tasks until none is left or the task budget of the query is used.
    void runTasks();
    void throwIfTasksLeft(const String & what) const;

    QueryPlanPtr buildBestPlan(GroupId subtree_root_group_id, const ExpressionProperties & required_properties);

    QueryPlan & query_plan;
    const QueryPlanOptimizationSettings & optimization_settings;
    bool optimize_was_called = false;

    VectorWithMemoryTracking<OptimizationRulePtr> transformation_rules;
    VectorWithMemoryTracking<OptimizationRulePtr> implementation_rules;
    VectorWithMemoryTracking<OptimizationRulePtr> enforcer_rules;

    /// The table statistics that the derivation reads. Owned here because
    /// `statistics_derivation` keeps a reference to it.
    OptimizerStatisticsPtr statistics;
    Memo memo{log};
    StackWithMemoryTracking<OptimizationTaskPtr> tasks;
    /// Limit the work in terms of optimization tasks instead of wall clock time, so that the plans do not depend on the
    /// system load. Microsoft SQL Server's optimizer team describes this in Andy Pavlo's seminar:
    /// https://www.youtube.com/watch?v=pQe1LQJiXN0
    size_t executed_tasks_limit = 0;
    size_t executed_tasks_count = 0;
    CostEstimator cost_estimator;
    StatisticsDerivation statistics_derivation;
    /// The statistics of `_internal_cascades_statistics`, and the identities of the groups, which name the groups for the
    /// import, the export of `EXPLAIN cascades_choices = 3` and the pins.
    std::optional<ImportedStatistics> imported_statistics;
    std::optional<Fingerprints> group_identities;
};

}
