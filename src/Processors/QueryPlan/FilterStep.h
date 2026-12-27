#pragma once

#include <Core/ShortCircuitFunctionEvaluation.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/ActionsDAG.h>

#include <optional>

namespace DB
{

/// What `FilterStep::pruneDAGOutputsByPosition` did.
struct FilterDAGOutputPruningResult
{
    bool changed = false;
    /// The positions of the input header that the remaining outputs and the filter do not need, sorted.
    VectorWithMemoryTracking<size_t> unneeded_input_positions;
};

/// Can the atom be evaluated before the atoms that precede it in the AND chain? See the definition.
bool canBeMovedToTheFrontOfAndChain(const ActionsDAG::Node * node);

/// The order in which `FilterStep` evaluates the atoms of an AND chain, given from left to right. With short-circuit evaluation
/// and `short_circuit_function_evaluation_reorder_arguments`, a cheap atom is evaluated before the heavy atoms in front of it.
ActionsDAG::NodeRawConstPtrs getAndChainEvaluationOrder(
    ActionsDAG::NodeRawConstPtrs atoms, ShortCircuitFunctionEvaluation short_circuit_function_evaluation, bool reorder_arguments);

/// Implements WHERE, HAVING operations. See FilterTransform.
class FilterStep : public ITransformingStep
{
public:
    FilterStep(
        const SharedHeader & input_header_,
        ActionsDAG actions_dag_,
        String filter_column_name_,
        bool remove_filter_column_);

    FilterStep(const FilterStep & other)
        : ITransformingStep(other)
        , actions_dag(other.actions_dag.clone())
        , filter_column_name(other.filter_column_name)
        , remove_filter_column(other.remove_filter_column)
        , condition(other.condition)
        , condition_from_plan(other.condition_from_plan)
        , prefiltered_conditions(other.prefiltered_conditions)
        , optimize_constant_columns_after_filter(other.optimize_constant_columns_after_filter)
    {}

    [[nodiscard]] String getName() const override { return "Filter"; }
    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] const ActionsDAG & getExpression() const { return actions_dag; }
    ActionsDAG & getExpression() { return actions_dag; }
    [[nodiscard]] const String & getFilterColumnName() const { return filter_column_name; }
    [[nodiscard]] bool removesFilterColumn() const { return remove_filter_column; }

    void setConditionForQueryConditionCache(UInt64 condition_hash_, const String & condition_);
    [[nodiscard]] bool hasConditionForQueryConditionCache() const { return condition.has_value(); }
    /// Forget a previously attached query condition cache key, e.g. when a later optimization pass
    /// discovers that the filter's verdict is no longer reusable across executions.
    void resetConditionForQueryConditionCache() { condition.reset(); }
    /// Folds a plan-level salt into the already set condition hash (see `updateQueryConditionCache`).
    void saltConditionForQueryConditionCache(UInt64 salt);

    /// The value of `optimize_constant_columns_after_filter` from the context the filter was planned in.
    /// It can differ from the value in the query context, e.g. for a subquery with its own `SETTINGS`.
    /// If not set, `FilterTransform` reads the setting from the query context.
    void setOptimizeConstantColumnsAfterFilter(std::optional<bool> value) { optimize_constant_columns_after_filter = value; }
    [[nodiscard]] std::optional<bool> getOptimizeConstantColumnsAfterFilter() const { return optimize_constant_columns_after_filter; }
    /// The value for a filter combined from two filters: the optimization stays disabled if either disabled it.
    static std::optional<bool> combineOptimizeConstantColumnsAfterFilter(std::optional<bool> lhs, std::optional<bool> rhs);

    static bool canUseType(const DataTypePtr & type);

    /// The rows of the chunks with `PrefilteredChunkInfo` with `token` already passed the conditions with these hashes
    /// (see `optimize_move_to_prewhere_if_final_non_intersecting`), so they are not evaluated again for these chunks.
    void setPrefilteredConditions(UInt64 token, UnorderedSetWithMemoryTracking<UInt64> condition_hashes);
    /// Takes over the prefiltered conditions of `other`, which this step replaces. Conditions are matched by hash, so any
    /// condition that this step computes differently is evaluated for all chunks.
    void copyPrefilteredConditions(const FilterStep & other) { prefiltered_conditions = other.prefiltered_conditions; }
    /// Adds the conditions that the rows of all chunks passed, like the columns of PREWHERE conditions, if there are prefiltered conditions.
    void addPrefilteredConditions(const UnorderedSetWithMemoryTracking<UInt64> & condition_hashes);

    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    [[nodiscard]] bool hasCorrelatedExpressions() const override { return actions_dag.hasCorrelatedColumns(); }
    void decorrelateActions() { actions_dag.decorrelate(); }

    [[nodiscard]] bool canRemoveUnusedColumns() const override;
    RemoveUnusedColumnsResult removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs) override;

    [[nodiscard]] UnneededInputPositions getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const override;

    [[nodiscard]] VectorWithMemoryTracking<ColumnsToSubcolumns> getNeededSubcolumns(const ColumnsToSubcolumns & needed) const override;
    ReplacedColumns
    replaceColumnsWithSubcolumns(const ColumnsToSubcolumns & needed, const VectorWithMemoryTracking<ReplacedColumns> & replaced) override;

    [[nodiscard]] bool supportsDataflowStatisticsCollection() const override { return true; }

    /// Removes the outputs of a filter DAG at `unneeded_output_positions` of its output header, and says which input
    /// positions the remaining outputs and the filter do not need. For a filter that is not a step of its own, as
    /// PREWHERE and the row policy filter of `ReadFromMergeTree` are.
    static FilterDAGOutputPruningResult pruneDAGOutputsByPosition(
        ActionsDAG & dag,
        const String & filter_column_name,
        bool & remove_filter_column,
        const Block & input_header,
        const VectorWithMemoryTracking<size_t> & unneeded_output_positions);

    /// The input positions `pruneDAGOutputsByPosition` would say are unneeded, without changing the DAG.
    static VectorWithMemoryTracking<size_t> getUnneededInputPositions(
        const ActionsDAG & dag,
        const String & filter_column_name,
        bool remove_filter_column,
        const Block & input_header,
        const VectorWithMemoryTracking<size_t> & unneeded_output_positions);

    /// For each column of the output header of a filter DAG, the position of the input column it is, unchanged: one the
    /// filter passes through, or an input the DAG outputs as it is. Nothing for a column the DAG computes, an alias too.
    static VectorWithMemoryTracking<std::optional<size_t>> mapOutputsToInputs(
        const ActionsDAG & dag,
        const String & filter_column_name,
        bool remove_filter_column,
        const Block & input_header);

private:
    void updateOutputHeader() override;

    /// Everything removeUnusedColumns needs to know, computed without touching the DAG.
    /// Shared by removeUnusedColumns, getUnneededColumns and pruneDAGOutputsByPosition so their answers cannot differ.
    struct UnneededColumnsPlan
    {
        /// One entry per column of the input header, in header order.
        VectorWithMemoryTracking<InputColumnUsage> input_columns;
        /// The DAG outputs nobody needs, as positions in `getOutputs` before any is removed, sorted.
        /// Never contains the filter column: it is needed to filter, whether or not anyone reads it.
        /// Unlike for the other steps, these are not just the caller's positions.
        /// The header the caller counts in may have the filter column erased from it,
        /// so the caller's positions are shifted back over that column first.
        VectorWithMemoryTracking<size_t> unneeded_dag_positions;
        /// The caller's positions the step drops: a pass-through column after a needed one of the same name is kept,
        /// even if nobody needs it.
        VectorWithMemoryTracking<size_t> dropped_output_positions;

        /// Whether the filter column is removed from the output header after the pruning: it already was, or nobody
        /// reads it any more.
        bool remove_filter_column = false;

        /// Whether the output header changes.
        bool changes_output_header = false;

        /// The DAG outputs that remain, in their order.
        [[nodiscard]] ActionsDAG::NodeRawConstPtrs neededDAGOutputs(const ActionsDAG::NodeRawConstPtrs & outputs) const;

        /// The part of the pruning that concerns the outputs: the outputs that remain, and the filter column flag.
        void applyToOutputs(ActionsDAG & dag, bool & remove_filter_column_) const;

        /// The positions of the input header nothing needs any more: the columns neither read nor passed on.
        [[nodiscard]] VectorWithMemoryTracking<size_t> unneededInputPositions() const;

        /// What the pruning did, once the outputs are pruned and removeUnusedActions has said whether it erased a node.
        [[nodiscard]] FilterDAGOutputPruningResult toResult(bool removed_any_action) const;
    };

    static UnneededColumnsPlan analyzeUnneededColumns(
        const ActionsDAG & dag,
        const String & filter_column_name,
        bool remove_filter_column,
        const Block & input_header,
        const VectorWithMemoryTracking<size_t> & unneeded_output_positions);

    [[nodiscard]] UnneededColumnsPlan analyzeUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const;

    ActionsDAG actions_dag;
    String filter_column_name;
    bool remove_filter_column;

    std::optional<std::pair<UInt64, String>> condition; /// for query condition cache
    /// The `condition` was read from a serialized plan, and nothing verified that it describes this filter.
    /// Such a key may feed only a per-query sink, never the shared cache (see `transformPipeline`).
    bool condition_from_plan = false;

    struct PrefilteredConditions
    {
        UInt64 token = 0;
        UnorderedSetWithMemoryTracking<UInt64> condition_hashes;
    };
    std::optional<PrefilteredConditions> prefiltered_conditions;
    std::optional<bool> optimize_constant_columns_after_filter;
};

}
