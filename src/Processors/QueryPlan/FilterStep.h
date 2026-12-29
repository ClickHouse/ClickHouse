#pragma once

#include <Core/ShortCircuitFunctionEvaluation.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/BoundActions.h>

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
    /// For an expression that has no binding: each input reads the column that the rule of names gives,
    /// and the filter column is the first output of its name.
    FilterStep(
        const SharedHeader & input_header_,
        ActionsDAG actions_dag_,
        String filter_column_name_,
        bool remove_filter_column_);

    /// For an expression of another step, or a part of it: the caller says which column each input reads,
    /// and which output is the filter column.
    FilterStep(
        const SharedHeader & input_header_,
        BoundActions actions_,
        size_t filter_output_,
        bool remove_filter_column_);

    FilterStep(const FilterStep & other)
        : ITransformingStep(other)
        , actions(other.actions.clone())
        , filter_output(other.filter_output)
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

    [[nodiscard]] const ActionsDAG & getExpression() const { return actions.dag; }
    /// The column of the input header that each input of the expression reads.
    [[nodiscard]] const InputPositions & getInputPositions() const { return actions.input_positions; }
    [[nodiscard]] const BoundActions & getBoundExpression() const { return actions; }

    /// Whether the rule of names connects each input to the column that it reads.
    [[nodiscard]] bool readsByNames() const { return actions.followsNames(*input_headers.front()); }

    /// Gives the expression away. The step has no expression after that, so the caller replaces or unlinks it.
    [[nodiscard]] BoundActions takeExpression() { return std::move(actions); }

    /// Gives the expression away for an `ExpressionStep` that replaces a filter that passes every row:
    /// the filter column is not an output if the step removes it. The caller removes the unused actions.
    [[nodiscard]] BoundActions takeExpressionWithoutFilter();

    /// Installs another expression over another child.
    void replaceExpression(SharedHeader input_header_, BoundActions actions_, size_t filter_output_);

    /// Installs an expression that the caller made from a copy of the current one.
    /// The edit kept the inputs and their order, so each input reads the same column.
    void replaceExpressionKeepingInputs(ActionsDAG actions_dag_, size_t filter_output_);

    /// The splits of `ActionsDAG` that move conjuncts of the predicate out, for a filter below the child.
    /// The remainder stays in the step, with every input and with the filter column at its place.
    /// The step is unchanged when nothing is split.
    template <typename... Args>
    auto splitActionsForFilterPushDown(Args &&... args)
    {
        return actions.dag.splitActionsForFilterPushDown(filter_output, remove_filter_column, std::forward<Args>(args)...);
    }

    template <typename... Args>
    auto splitActionsForJOINFilterPushDown(Args &&... args)
    {
        return actions.dag.splitActionsForJOINFilterPushDown(filter_output, remove_filter_column, std::forward<Args>(args)...);
    }

    /// Removes the conditions that use a join runtime filter. Returns whether there are no other conditions:
    /// the caller replaces the step with an `ExpressionStep` then.
    [[nodiscard]] bool removeJoinRuntimeFilterConditions()
    {
        return actions.dag.removeJoinRuntimeFilterConditions(filter_output, remove_filter_column);
    }

    /// Makes the filter column a constant again after a pushdown took the constant part of the predicate away:
    /// the steps above still expect a constant. Returns false when the column cannot be replaced.
    bool constifyFilterColumn(const ColumnPtr & original_const_column);

    /// Makes the filter column a full column after a pushdown left a constant, when the steps above expect a full one.
    void materializeFilterColumn();

    /// The index of the filter column in the outputs of the expression.
    [[nodiscard]] size_t getFilterOutput() const { return filter_output; }
    [[nodiscard]] const ActionsDAG::Node & getFilterNode() const { return *actions.dag.getOutputs()[filter_output]; }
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

    [[nodiscard]] bool hasCorrelatedExpressions() const override { return actions.dag.hasCorrelatedColumns(); }
    /// Reads the correlated columns from the decorrelated child and returns every column of this child.
    void decorrelate(SharedHeader decorrelated_input_header);

    /// Returns `node` of the expression under `name` as the last column. The other columns keep their positions:
    /// the expression reads the columns that passed through and returns them in their order.
    void appendOutputAfterPassThroughColumns(const ActionsDAG::Node & node, const String & name);

    [[nodiscard]] bool canRemoveUnusedColumns() const override;
    RemoveUnusedColumnsResult removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs) override;

    [[nodiscard]] UnneededInputPositions getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const override;

    [[nodiscard]] VectorWithMemoryTracking<ColumnsToSubcolumns> getNeededSubcolumns(const ColumnsToSubcolumns & needed) const override;
    ReplacedColumns replaceColumnsWithSubcolumns(
        const ColumnsToSubcolumns & needed,
        const VectorWithMemoryTracking<ReplacedColumns> & replaced,
        const SharedHeaders & new_input_headers) override;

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

    /// The same for this step.
    [[nodiscard]] VectorWithMemoryTracking<std::optional<size_t>> mapOutputsToInputs() const;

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

        /// The index of the filter column in the DAG outputs that remain.
        size_t filter_output = 0;

        /// Whether the output header changes.
        bool changes_output_header = false;

        /// The DAG outputs that remain, in their order.
        [[nodiscard]] ActionsDAG::NodeRawConstPtrs neededDAGOutputs(const ActionsDAG::NodeRawConstPtrs & outputs) const;

        /// The part of the pruning that concerns the outputs: the outputs that remain, and the filter column.
        void applyToOutputs(ActionsDAG & dag, size_t & filter_output_, bool & remove_filter_column_) const;

        /// The positions of the input header nothing needs any more: the columns neither read nor passed on.
        [[nodiscard]] VectorWithMemoryTracking<size_t> unneededInputPositions() const;

        /// What the pruning did, once the outputs are pruned and removeUnusedActions has said whether it erased a node.
        [[nodiscard]] FilterDAGOutputPruningResult toResult(bool removed_any_action) const;
    };

    /// `header_columns` says which input of `dag` reads each column of `input_header`.
    static UnneededColumnsPlan analyzeUnneededColumns(
        const ActionsDAG & dag,
        size_t filter_output,
        bool remove_filter_column,
        const Block & input_header,
        const HeaderColumnsToInputs & header_columns,
        const VectorWithMemoryTracking<size_t> & unneeded_output_positions);

    [[nodiscard]] UnneededColumnsPlan analyzeUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const;

    static VectorWithMemoryTracking<std::optional<size_t>> mapOutputsToInputs(
        const ActionsDAG & dag, size_t filter_output, bool remove_filter_column, const HeaderColumnsToInputs & header_columns);

    /// The arguments of the constructor for an expression without a binding, in the form of the other constructor.
    struct BoundPredicate
    {
        BoundActions actions;
        size_t filter_output = 0;
    };

    static BoundPredicate bindByNames(ActionsDAG dag, const String & filter_column_name, bool remove_filter_column, const Block & input_header);

    FilterStep(const SharedHeader & input_header_, BoundPredicate predicate, bool remove_filter_column_);

    static Block transformHeader(const Block & input_header, const BoundActions & actions, size_t filter_output, bool remove_filter_column);

    /// Throws unless a reader that has only the expression, the name of the filter column and the header finds the
    /// stored positions and the filter column: the execution and the serialized plan use the names.
    void checkReadByNames() const;

    BoundActions actions;
    /// The index of the filter column in the outputs of the expression, before the step removes it.
    size_t filter_output;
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
