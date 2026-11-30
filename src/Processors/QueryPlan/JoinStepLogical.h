#pragma once

#include <memory>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <optional>
#include <string_view>
#include <utility>
#include <Interpreters/JoinOperator.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>

#include <span>
#include <Processors/QueryPlan/ISourceStep.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/QueryPlan/JoinStep.h>
#include <Processors/QueryPlan/JoinEstimation.h>
#include <Processors/QueryPlan/RelationEstimateInfo.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Core/Joins.h>
#include <Interpreters/JoinExpressionActions.h>

namespace DB
{

class StorageJoin;
class IKeyValueEntity;
struct JoinAlgorithmParams;
struct StorageID;

struct PreparedJoinStorage
{
    UnorderedMapWithMemoryTracking<String, String> column_mapping;

    /// At most one of these fields is set
    std::shared_ptr<StorageJoin> storage_join;
    std::shared_ptr<const IKeyValueEntity> storage_key_value;

    operator bool() const { return storage_join || storage_key_value; } /// NOLINT

    template <typename Visitor>
    void visit(Visitor && visitor)
    {
        if (storage_join)
            visitor(storage_join);
        else if (storage_key_value)
            visitor(storage_key_value);
    }
};


/** JoinStepLogical is a logical step for JOIN operation.
  * Doesn't contain any specific join algorithm or other execution details.
  * It's place holder for join operation with it's description that can be serialized.
  * Transformed to actual join step during plan optimization.
  */
class JoinStepLogical final : public IQueryPlanStep
{
public:
    JoinStepLogical(
        SharedHeader left_header_,
        SharedHeader right_header_,
        JoinOperator join_operator_,
        JoinExpressionActions join_expression_actions_,
        const NameSet & required_output_columns_,
        const UnorderedMapWithMemoryTracking<String, const ActionsDAG::Node *> & changed_types,
        bool use_nulls_,
        JoinSettings join_settings_,
        SortingStep::Settings sorting_settings_);

    JoinStepLogical(
        const SharedHeader & left_header_,
        const SharedHeader & right_header_,
        JoinOperator join_operator_,
        JoinExpressionActions join_expression_actions_,
        ActionsDAG::NodeRawConstPtrs actions_after_join_,
        JoinSettings join_settings_,
        SortingStep::Settings sorting_settings_);

    ~JoinStepLogical() override;

    [[nodiscard]] String getName() const override { return "JoinLogical"; }
    [[nodiscard]] String getSerializationName() const override { return "Join"; }

    QueryPipelineBuilderPtr updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings &) override;

    void describePipeline(FormatSettings & settings) const override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] const SortingStep::Settings & getSortingSettings() const { return sorting_settings; }
    [[nodiscard]] const JoinSettings & getJoinSettings() const { return join_settings; }
    JoinSettings & getJoinSettings() { return join_settings; }
    [[nodiscard]] const JoinOperator & getJoinOperator() const { return join_operator; }
    JoinOperator & getJoinOperator() { return join_operator; }

    [[nodiscard]] const ActionsDAG & getActionsDAG() const { return *expression_actions.getActionsDAG(); }
    [[nodiscard]] const JoinExpressionActions & getExpressionActions() const { return expression_actions; }

    [[nodiscard]] VectorWithMemoryTracking<JoinActionRef> getInputActions() const;
    [[nodiscard]] VectorWithMemoryTracking<JoinActionRef> getOutputActions() const;

    std::pair<JoinExpressionActions, JoinOperator> detachExpressions()
    {
        return {std::move(expression_actions), std::move(join_operator)};
    }

    [[nodiscard]] const JoinSettings & getSettings() const { return join_settings; }

    void serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const override;
    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    [[nodiscard]] bool hasCorrelatedExpressions() const override
    {
        return expression_actions.getActionsDAG()->hasCorrelatedColumns();
    }

    void addConditions(ActionsDAG actions_dag);

    /// Extract the part of the JOIN ON expression that can be evaluated on `side` alone, to be applied
    /// as a filter on that input.
    std::optional<ActionsDAG::ActionsForFilterPushDown> getFilterActions(
        JoinTableSide side, const SharedHeader & left_header, const SharedHeader & right_header);

    struct ActionsDAGWithKeys
    {
        ActionsDAG actions_dag;
        ActionsDAG::NodeRawConstPtrs keys;
    };

    std::optional<std::pair<ActionsDAGWithKeys, ActionsDAGWithKeys>>
    preCalculateKeys(const SharedHeader & left_header, const SharedHeader & right_header);

    static void buildPhysicalJoin(
        QueryPlan::Node & node,
        const QueryPlanOptimizationSettings & optimization_settings,
        QueryPlan::Nodes & nodes);

    [[nodiscard]] UnorderedSetWithMemoryTracking<JoinTableSide> typeChangingSides() const;

    [[nodiscard]] bool isOptimized() const { return optimized; }

    /// The runtime filter pass records its small-probe decision here instead of re-deciding per plan
    /// build, because the estimate it compares against is absent from a deserialized step. See
    /// `tryAddJoinRuntimeFilter`.
    [[nodiscard]] bool isRuntimeFilterDeclinedForSmallProbe() const { return runtime_filter_declined_small_probe; }
    void setRuntimeFilterDeclinedForSmallProbe() { runtime_filter_declined_small_probe = true; }
    void setRuntimeFilterKeepsMatchingRows() { runtime_filter_keeps_matching_rows = true; }

    /// Whether the runtime filter pass installed `BuildRuntimeFilterStep` / `__applyFilter` for this join.
    /// The physical `JoinStep` inherits it and refuses `clone` because of it, see `JoinStep::clone`.
    [[nodiscard]] bool hasRuntimeFilters() const { return has_runtime_filters; }
    void setHasRuntimeFilters() { has_runtime_filters = true; }
    [[nodiscard]] std::optional<UInt64> getResultRowsEstimation() const { return result_rows_estimation; }
    [[nodiscard]] std::optional<double> getEstimatedCost() const { return estimated_cost; }
    [[nodiscard]] std::optional<double> getEstimatedSelectivity() const { return estimated_selectivity; }
    [[nodiscard]] bool hasImpreciseEstimate() const { return imprecise_estimate; }
    [[nodiscard]] const UnorderedMapWithMemoryTracking<String, ColumnStats> & getResultColumnStats() const { return result_column_stats; }
    [[nodiscard]] std::optional<UInt64> getInputRowsEstimation(JoinTableSide side) const;

    void setOptimized(
        std::optional<UInt64> estimated_rows_ = {},
        UnorderedMapWithMemoryTracking<String, ColumnStats> column_stats_ = {},
        bool imprecise_estimate_ = false,
        std::optional<double> estimated_cost_ = {},
        std::optional<double> estimated_selectivity_ = {},
        UInt64 cluster_id_ = 0)
    {
        optimized = true;
        result_rows_estimation = estimated_rows_;
        result_column_stats = std::move(column_stats_);
        imprecise_estimate = imprecise_estimate_;
        estimated_cost = estimated_cost_;
        estimated_selectivity = estimated_selectivity_;
        cluster_id = cluster_id_;
    }

    [[nodiscard]] UInt64 getClusterId() const { return cluster_id; }

    void setInputLabels(String left_table_label_, String right_table_label_)
    {
        left_relation = RelationEstimateInfo{.name = std::move(left_table_label_)};
        right_relation = RelationEstimateInfo{.name = std::move(right_table_label_)};
    }

    void setInputRelations(RelationEstimateInfo left_relation_, RelationEstimateInfo right_relation_)
    {
        left_relation = std::move(left_relation_);
        right_relation = std::move(right_relation_);
    }

    [[nodiscard]] std::pair<std::reference_wrapper<const String>, std::reference_wrapper<const String>> getInputLabels() const
    {
        return {std::cref(left_relation.name), std::cref(right_relation.name)};
    }

    [[nodiscard]] String getReadableRelationName() const;

    [[nodiscard]] ActionsDAG::NodeRawConstPtrs getActionsAfterJoin() const { return actions_after_join; }

    [[nodiscard]] std::string_view getTableStatsHint() const { return table_stats_hint; }
    void setTableStatsHint(String table_stats_hint_) { table_stats_hint = std::move(table_stats_hint_); }

    [[nodiscard]] bool canRemoveUnusedColumns() const override;
    RemoveUnusedColumnsResult removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs) override;

    [[nodiscard]] UnneededInputPositions getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const override;

    /// The positions of the outputs with a name clash: computed from an input whose name a join condition reads and
    /// the header of its side has more than once. The physical join finds its keys by name and cannot tell such
    /// columns apart, so they are not touched: the join never removes them, and lazy materialization leaves them.
    [[nodiscard]] VectorWithMemoryTracking<size_t> getOutputPositionsWithNameClash() const;

    /// Passes a column of one side through the join unchanged: the join reads it from that side and outputs
    /// it under the same name, last. For the side the join can leave unmatched it comes out the way the join
    /// stands such a column - NULL where it is Nullable, the default otherwise - so a `Nullable` column
    /// passed through here tells which rows matched. Only the expressions change: the caller updates the
    /// input headers once it has passed what it needs.
    void addPassThroughColumn(const ColumnWithTypeAndName & column, JoinTableSide side);

    /// Makes an input the join already reads one of its outputs as well, last, the way
    /// `addPassThroughColumn` passes a new one. `input` must be an input of `getActionsDAG`.
    void addInputToOutputs(const ActionsDAG::Node * input);

    [[nodiscard]] bool isDisjunctionsOptimizationApplied() const { return disjunctions_optimization_applied; }
    void setDisjunctionsOptimizationApplied(bool v) { disjunctions_optimization_applied = v; }

    /// The algorithm the join order optimizer chose for this join, if any. `join_algorithms` stays the user's list: the
    /// physical join tries the planned algorithm first and falls back to that list.
    [[nodiscard]] std::optional<JoinAlgorithm> getPlannedAlgorithm() const { return planned_algorithm; }
    void setPlannedAlgorithm(JoinAlgorithm algorithm) { planned_algorithm = algorithm; }

    /// The list the physical join selects its algorithm from: the planned algorithm first, then the user's list.
    /// Anything that predicts that selection (such as `predictMergeJoinOutputOrder`) has to read this list.
    [[nodiscard]] std::vector<JoinAlgorithm> getEffectiveJoinAlgorithms() const; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- `JoinSettings::join_algorithms` is std::vector

    /// For a join planned as `full_sorting_merge`: the output column its result is sorted by, and whether it is sharded.
    struct PlannedMergeOrder
    {
        String column;
        bool sharded = false;
    };
    [[nodiscard]] const std::optional<PlannedMergeOrder> & getPlannedMergeOrder() const { return planned_merge_order; }
    void setPlannedMergeOrder(PlannedMergeOrder order) { planned_merge_order = std::move(order); }

    /// Swap left and right sides
    void swapInputs();

    /// The input a hash join builds its table from, and the input it streams through that table. The planner
    /// builds from the smaller input (`swapInputs`); a sorting join reads both inputs at once.
    static constexpr JoinTableSide getBuildSide() { return JoinTableSide::Right; }
    static constexpr JoinTableSide getProbeSide() { return JoinTableSide::Left; }
    /// The index of the input of `side`, which is also its index in the children of the plan node.
    static constexpr size_t getInputIndex(JoinTableSide side) { return side == JoinTableSide::Left ? 0 : 1; }

    static bool isDummyResultColumn(const ActionsDAG::Node & node);

    [[nodiscard]] UInt64 getRightHashTableCacheKey() const { return right_hash_table_cache_key; }
    void setRightHashTableCacheKey(UInt64 right_hash_table_cache_key_) { right_hash_table_cache_key = right_hash_table_cache_key_; }

    /// Whether both join inputs can be efficiently read in the order of the join keys, so that the
    /// pre-join sorts of a merge join become cheap (`FinishSorting`) or disappear. An input qualifies when
    /// it is a `MergeTree` read whose primary key starts with its join keys, or the output of a nested merge
    /// join sorted by them. This is what makes the `sorted_merge` / `parallel_sorted_merge` algorithms
    /// selectable; the method returns false right away when neither is in `join_algorithm`. Used by two
    /// passes that must agree: `tryAddJoinRuntimeFilter` (an eligible sorted-merge join must not get a
    /// runtime filter, which would force a hash algorithm) and `buildPhysicalJoin` (the actual selection).
    /// The result is memoized; `node` must be the plan node holding this step.
    bool inputsCanBeReadInJoinKeyOrder(const QueryPlan::Node & node);

    /// The order of this join's output, if the algorithm it is predicted to select is a merge join, as
    /// `mergeJoinOutputOrder` of `JoinStepLogical.cpp` describes it: for every position of the merge-join
    /// sort description, the output columns sorted at that position. Empty when a non-merge algorithm is
    /// predicted or the output is not sorted. Only needed while a join above this one is inspected before
    /// this one is physical (the runtime-filter pass with parallel replicas); on the physical plan the
    /// selected algorithm is read from the `JoinStep` instead. `node` must be the plan node holding this step.
    VectorWithMemoryTracking<Names> predictMergeJoinOutputOrder(const QueryPlan::Node & node);
    [[nodiscard]] bool isPartialMergeJoinSupported() const;

    /// Whether `grace_hash` in `join_algorithm` is left to the next listed algorithm: without a spill
    /// threshold it cannot run, and `tryCreateJoin` skips it when it is not listed alone.
    [[nodiscard]] bool isGraceHashJoinSkipped() const;

    /// Whether `GraceHashJoin` supports the kind, strictness and condition of this join.
    [[nodiscard]] bool isGraceHashJoinSupported() const;

    /// `applyParallelReplicas` may replace a join input with a distributed read after
    /// `tryAddJoinRuntimeFilter` memoized the eligibility on the pre-rewrite plan. The stale `true`
    /// would keep selecting a merge join whose input is no longer readable in order, so drop the
    /// memoized value and let `buildPhysicalJoin` decide on the final plan (falling through to the
    /// next algorithm of `join_algorithm`).
    void resetInputsCanBeReadInJoinKeyOrder() { inputs_can_be_read_in_join_key_order.reset(); }

    /// Set by `tryAddJoinRuntimeFilter` when it skipped planting a runtime filter because an eligible
    /// `sorted_merge` / `parallel_sorted_merge` won the selection. When `applyParallelReplicas` later
    /// invalidates that eligibility (see `resetInputsCanBeReadInJoinKeyOrder`), the filter pass is
    /// re-run for exactly these joins, so the algorithm the selection now falls through to gets its
    /// runtime filter back.
    [[nodiscard]] bool isRuntimeFilterSuppressedForSortedMerge() const { return runtime_filter_suppressed_for_sorted_merge; }
    void setRuntimeFilterSuppressedForSortedMerge() { runtime_filter_suppressed_for_sorted_merge = true; }
    void resetRuntimeFilterSuppressedForSortedMerge() { runtime_filter_suppressed_for_sorted_merge = false; }

    [[nodiscard]] UInt64 getJoinOutputCacheKey() const { return join_output_cache_key; }
    void setJoinOutputCacheKey(UInt64 join_output_cache_key_) { join_output_cache_key = join_output_cache_key_; }

protected:
    [[nodiscard]] SharedHeader calculateOutputHeader(const NameSet & required_output_columns_set) const;
    void updateOutputHeader() override;

    bool isDummyColumnOfThisStep(const ActionsDAG::Node * node) const;

    /// Everything removeUnusedColumns needs to know, computed without touching the step.
    /// Shared by removeUnusedColumns and getUnneededColumns so their answers cannot differ.
    struct UnneededColumnsPlan
    {
        /// What the join does not need of each side.
        UnneededInputPositions unneeded_input_positions;
        /// The DAG outputs that go away, as positions in `getOutputs()`, sorted:
        /// the unneeded ones, except an existing dummy column.
        /// A dropped output is also erased from `actions_after_join`, the nodes computed on the joined block,
        /// so that the list does not point to a node removed from the DAG.
        /// The dummy column, when one is added, is appended after the outputs that remain.
        VectorWithMemoryTracking<size_t> dropped_output_positions;
        /// Nodes that have to survive pruning besides the kept outputs: the join conditions, and one
        /// input per side that would otherwise lose every column.
        ActionsDAG::NodeRawConstPtrs extra_pruning_roots;

        /// Whether removeUnusedActions would erase any node.
        bool removes_any_action = false;
        /// Set when no output is left and the step has to put its dummy column back.
        bool adds_dummy_output = false;
    };

    [[nodiscard]] UnneededColumnsPlan analyzeUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const;

    [[nodiscard]] VectorWithMemoryTracking<std::pair<String, String>> describeJoinProperties() const;
    [[nodiscard]] JoinEstimation getEstimation() const;

    JoinExpressionActions expression_actions;
    JoinOperator join_operator;

    /// These are the nodes which are used to split expressions calculated before and after join
    /// Nodes from this list are used as inputs for ActionsDAG executed after join operation
    /// It can be input or node with toNullable function applied to input
    ActionsDAG::NodeRawConstPtrs actions_after_join = {};

    JoinSettings join_settings;
    SortingStep::Settings sorting_settings;

    /// Whether the join order was already chosen. A copy of this step, whether made by `clone` or taken
    /// over the wire, carries it, so that whoever receives the copy does not choose an order again.
    bool optimized = false;

    /// Whether the runtime filter pass already declined this join because its probe side is small
    /// (`join_runtime_filter_min_probe_rows`). Travels with the step for the same reason `optimized`
    /// does: the comparison behind it reads a row estimate, which no copy taken over the wire has.
    bool runtime_filter_declined_small_probe = false;

    /// The runtime filter pass of this host added a filter that passes mostly the rows which match.
    /// Not serialized: a host adds its own.
    bool runtime_filter_keeps_matching_rows = false;

    /// The sender estimated the right side below `min_rows_for_packed_string_keys_in_hash_join`. Set only on a step taken
    /// over the wire, which has no row estimate. A host with no row estimate of its own follows it.
    bool sender_estimated_small_right_side = false;

    /// Whether the runtime filter pass added runtime filters for this join. Travels with the step, so that
    /// the physical step built from a copy also knows that its plan carries runtime filter identities.
    bool has_runtime_filters = false;

    /// Runtime info, do not serialize

    /// The join key pairs a merge join would sort its inputs by, in the order of its sort description
    /// (equality keys first, the `ASOF` inequality key last), as the raw operand column names. Returns
    /// false when the join has a shape a merge join cannot execute (kind, strictness, a one-sided or
    /// disjunctive condition, differently typed or null-safe nullable keys). With `allow_converted_keys`,
    /// differently typed keys are accepted, and the name of a side that the type conversion rewrites is empty.
    [[nodiscard]] bool collectMergeJoinKeys(Names & left_keys, Names & right_keys, bool allow_converted_keys = false) const;

    /// Memoized result of `inputsCanBeReadInJoinKeyOrder`.
    std::optional<bool> inputs_can_be_read_in_join_key_order;

    /// See `isRuntimeFilterSuppressedForSortedMerge`.
    bool runtime_filter_suppressed_for_sorted_merge = false;

    std::optional<UInt64> result_rows_estimation = {};
    std::optional<double> estimated_cost = {};
    std::optional<double> estimated_selectivity = {};
    UInt64 cluster_id = 0;
    UnorderedMapWithMemoryTracking<String, ColumnStats> result_column_stats = {};

    /// True when the row count estimation used by join reordering was derived from the primary index
    /// rather than column statistics (because `use_statistics` is enabled but statistics are missing).
    bool imprecise_estimate = false;
    UInt64 right_hash_table_cache_key = 0;
    UInt64 join_output_cache_key = 0;

    RelationEstimateInfo left_relation;
    RelationEstimateInfo right_relation;

    /// Table statistics hint passed via query parameter, consumed by the Cascades optimizer.
    String table_stats_hint;

    std::unique_ptr<JoinAlgorithmParams> join_algorithm_params;
    VolumePtr tmp_volume;
    TemporaryDataOnDiskScopePtr tmp_data;

private:

    bool disjunctions_optimization_applied = false;
    std::optional<JoinAlgorithm> planned_algorithm;
    std::optional<PlannedMergeOrder> planned_merge_order;
};


/// Intentionally does not implement `clone` (unlike `JoinStep`): it owns `prepared_join_storage`,
/// a live handle into `StorageJoin` or an `IKeyValueEntity`, whose sharing semantics between two
/// executing plans are not defined, and its own `child_plan`. `IN`-subquery plans with this step
/// take the destructive fallback in `FutureSetFromSubquery::buildOrderedSetInplace`.
class JoinStepLogicalLookup final : public ISourceStep
{
public:
    JoinStepLogicalLookup(QueryPlan child_plan_, PreparedJoinStorage prepared_join_storage_, bool use_nulls_);

    void initializePipeline(QueryPipelineBuilder &, const BuildQueryPipelineSettings &) override;
    String getName() const override { return "JoinStepLogicalLookup"; }

    QueryPlanRawPtrs getChildPlans(bool /*for_explain*/) override;
    QueryPlanRawPtrs getBuiltChildPlans() override;

    PreparedJoinStorage & getPreparedJoinStorage() { return prepared_join_storage; }

    bool useNulls() const { return use_nulls; }

    void optimize(const QueryPlanOptimizationSettings & optimization_settings);
private:
    PreparedJoinStorage prepared_join_storage;
    QueryPlan child_plan;

    bool use_nulls = false;
    bool optimized = false;
};

std::string_view joinTypePretty(JoinKind join_kind, JoinStrictness strictness);

/// Whether the InequalityJoin algorithm is preferred for this join: `inequality` is listed first in
/// `join_algorithm` and the ON expression has two inequality conditions the operator can take.
/// For optimization passes that would otherwise claim the join for a hash-family algorithm
/// (e.g. runtime filters). The condition eligibility is the same one the conversion to the
/// physical step applies, so `true` means InequalityJoin takes the join unless the right side is a
/// prepared `Join` storage (which those passes exclude on their own).
bool isInequalityJoinPreferred(const JoinOperator & join_operator, const JoinSettings & join_settings);


}
