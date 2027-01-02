#pragma once

#include <Core/ResultColumnOrigin.h>
#include <Interpreters/IInterpreter.h>
#include <Interpreters/SelectQueryOptions.h>

#include <Planner/Planner.h>
#include <Processors/QueryPlan/Optimizations/QueryPlanOptimizationSettings.h>
#include <Interpreters/Context_fwd.h>

#include <functional>

namespace DB
{

class ActionsDAG;
class QueryPlan;

struct BuiltSetsByHash;
using BuiltSetsByHashPtr = std::shared_ptr<BuiltSetsByHash>;

class IQuerySnapshotParticipant;
using QuerySnapshotParticipantPtr = std::shared_ptr<IQuerySnapshotParticipant>;

class InterpreterSelectQueryAnalyzer : public IInterpreter
{
public:
    /** Initialize interpreter with query AST.
      * Optional post_filter is an outer filter pushed down from the caller (e.g. StorageView, to support skip unused shards)
      */
    InterpreterSelectQueryAnalyzer(const ASTPtr & query_,
        const ContextPtr & context_,
        const SelectQueryOptions & select_query_options_,
        const Names & column_names = {},
        const ActionsDAG * post_filter_ = nullptr);

    /** Initialize interpreter with query AST and storage.
      * After query tree is built left most table expression is replaced with table node that
      * is initialized with provided storage.
      */
    InterpreterSelectQueryAnalyzer(
        const ASTPtr & query_,
        const ContextPtr & context_,
        const SelectQueryOptions & select_query_options_,
        const StoragePtr & storage_,
        const Names & column_names = {});

    /** Initialize interpreter with query tree.
      * No query tree passes are applied.
      */
    InterpreterSelectQueryAnalyzer(const QueryTreeNodePtr & query_tree_,
        const ContextPtr & context_,
        const SelectQueryOptions & select_query_options_);

    ContextPtr getContext() const
    {
        return context;
    }

    SharedHeader getSampleBlock();
    /// Returns the output header and the planner context.
    /// Note: if the plan was injected via setQueryPlan() (cache-hit path), the returned
    /// PlannerContextPtr will be null because planning was skipped. Callers that need a
    /// non-null PlannerContextPtr must use the static overload, which always runs planning.
    std::pair<SharedHeader, PlannerContextPtr> getSampleBlockAndPlannerContext();

    static SharedHeader getSampleBlock(const ASTPtr & query,
        const ContextPtr & context,
        const SelectQueryOptions & select_query_options = {});

    static SharedHeader getSampleBlock(const QueryTreeNodePtr & query_tree,
        const ContextPtr & context_,
        const SelectQueryOptions & select_query_options = {});

    static std::pair<SharedHeader, PlannerContextPtr> getSampleBlockAndPlannerContext(const QueryTreeNodePtr & query_tree,
        const ContextPtr & context_,
        const SelectQueryOptions & select_query_options = {});

    BlockIO execute() override;

    /// Inject a pre-built query plan (e.g. from the query plan cache).
    /// Must be called before any method that triggers buildQueryPlanIfNeeded().
    void setQueryPlan(QueryPlan && plan)
    {
        planner.setQueryPlan(std::move(plan));
    }

    QueryPlan & getQueryPlan();

    QueryPlan && extractQueryPlan() &&;

    /// `after_plan_optimization`, if set, is called with the optimized plan before the pipeline is built from it.
    using QueryPlanCallback = std::function<void(QueryPlan &, const QueryPlanOptimizationSettings &)>;
    QueryPipelineBuilder buildQueryPipeline(const QueryPlanCallback & after_plan_optimization = {}, QuerySnapshotParticipantPtr query_snapshot_participant = nullptr);

    /// Registers the interpreter context as a distributed-plan decision context of the built plan and
    /// runs `applyDistributedPlanFallbackToLocal` on it. When the fallback applies, the plan writes
    /// `make_distributed_plan = false` into every registered context: this one and the query tree node
    /// contexts the planners registered. Second-pass index analysis reads the setting live from the
    /// contexts the plan steps captured when it builds `IN`-subquery sets. Must run before
    /// `QueryPlanOptimizationSettings` is constructed from the context. Idempotent.
    void applyDistributedPlanFallbackIfNeeded();

    void addStorageLimits(const StorageLimitsList & storage_limits);

    void setPlanLogCapture(QueryPlanLogCapturePtr log_capture) override { plan_log_capture = std::move(log_capture); }

    bool supportsTransactions() const override { return true; }

    bool ignoreLimits() const override { return select_query_options.ignore_limits; }

    bool ignoreQuota() const override { return select_query_options.ignore_quota; }

    const Planner & getPlanner() const { return planner; }

    Planner & getPlanner() { return planner; }

    const QueryTreeNodePtr & getQueryTree() const { return query_tree; }

    /// The origins of the result columns, collected before the query tree optimizations.
    /// Empty if the interpreter is constructed from an already built query tree.
    const ResultColumnOrigins & getResultColumnOrigins() const { return result_column_origins; }

    const QueryPlanWithParallelReplicasBuilder & getQueryPlanWithParallelReplicasBuilder() const
    {
        return query_plan_with_parallel_replicas_builder;
    }

private:
    ASTPtr query;
    ContextMutablePtr context;
    SelectQueryOptions select_query_options;
    /// Must be declared before `query_tree`: it is filled while building the query tree.
    ResultColumnOrigins result_column_origins;
    QueryTreeNodePtr query_tree;
    Planner planner;
    QueryPlanLogCapturePtr plan_log_capture;

    QueryPlanWithParallelReplicasBuilder query_plan_with_parallel_replicas_builder;
};

void replaceStorageInQueryTree(QueryTreeNodePtr & query_tree, const ContextPtr & context, const StoragePtr & storage);

/// The view source of `context` if the analysis reads it (`reads_view_source`), else nullptr.
/// The inner query of an ordinary view always reads the table itself.
StoragePtr getViewSourceIfRead(const ContextPtr & context, bool reads_view_source);

}
