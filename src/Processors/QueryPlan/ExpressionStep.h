#pragma once

#include <Processors/QueryPlan/ITransformingStep.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/BoundActions.h>

namespace DB
{

class ExpressionTransform;
class JoiningTransform;

/// Calculates specified expression. See ExpressionTransform.
class ExpressionStep : public ITransformingStep
{
public:
    /// For an expression that has no binding: each input reads the column that the rule of names gives.
    explicit ExpressionStep(SharedHeader input_header_, ActionsDAG actions_dag_);
    /// For an expression of another step, or a part of it: the caller says which column each input reads.
    ExpressionStep(SharedHeader input_header_, BoundActions actions_);

    /// `output_header_` must be the header that `actions_` computes from `input_header_`.
    ExpressionStep(SharedHeader input_header_, BoundActions actions_, SharedHeader output_header_);

    /// Whether a header computed from `actions_dag` earlier can differ from a new evaluation.
    static bool headerCanChange(const ActionsDAG & actions_dag);

    ExpressionStep(const ExpressionStep & other)
        : ITransformingStep(other)
        , actions(other.actions.clone())
        , parallelize_single_stream(other.parallelize_single_stream)
        , can_compile_expressions(other.can_compile_expressions)
    {}

    [[nodiscard]] String getName() const override { return "Expression"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] const ActionsDAG & getExpression() const { return actions.dag; }
    /// The column of the input header that each input of the expression reads.
    [[nodiscard]] const InputPositions & getInputPositions() const { return actions.input_positions; }
    [[nodiscard]] const BoundActions & getBoundExpression() const { return actions; }

    /// Whether the rule of names connects each input to the column that it reads.
    [[nodiscard]] bool readsByNames() const { return actions.followsNames(*input_headers.front()); }

    /// Gives the expression away. The step has no expression after that, so the caller replaces or unlinks it.
    [[nodiscard]] BoundActions takeExpression() { return std::move(actions); }

    /// Installs another expression over another child.
    void replaceExpression(SharedHeader input_header_, BoundActions actions_);

    void disableCompilation() { can_compile_expressions = false; }

    void describeActions(JSONBuilder::JSONMap & map) const override;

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

    [[nodiscard]] bool supportsDataflowStatisticsCollection() const override { return true; }

    [[nodiscard]] bool canRemoveUnusedColumns() const override;
    RemoveUnusedColumnsResult removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs) override;

    [[nodiscard]] UnneededInputPositions getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const override;

    [[nodiscard]] VectorWithMemoryTracking<ColumnsToSubcolumns> getNeededSubcolumns(const ColumnsToSubcolumns & needed) const override;
    ReplacedColumns replaceColumnsWithSubcolumns(
        const ColumnsToSubcolumns & needed,
        const VectorWithMemoryTracking<ReplacedColumns> & replaced,
        const SharedHeaders & new_input_headers) override;

    /// `transformPipeline` decides on its own whether the parallel evaluation is also safe,
    /// so this may be set on any expression.
    void setParallelizeSingleStream() { parallelize_single_stream = true; }
    [[nodiscard]] bool isSingleStreamParallelized() const { return parallelize_single_stream; }

private:
    void updateOutputHeader() override;

    /// Everything removeUnusedColumns needs to know, computed without touching the step.
    /// Shared by removeUnusedColumns and getUnneededColumns so their answers cannot differ.
    struct UnneededColumnsPlan
    {
        /// One entry per column of the input header, in header order.
        VectorWithMemoryTracking<InputColumnUsage> input_columns;
        /// The positions nobody needs that the step drops, which are the outputs that go away. A pass-through
        /// column after a needed one of the same name is kept, even if nobody needs it.
        VectorWithMemoryTracking<size_t> unneeded_output_positions;
        /// How many of them index the DAG's outputs. The output header holds the DAG outputs first and the
        /// pass-through columns after, so the unneeded DAG outputs are a prefix of `unneeded_output_positions`.
        size_t unneeded_dag_position_count = 0;

        /// The DAG outputs that remain, in their order.
        [[nodiscard]] ActionsDAG::NodeRawConstPtrs neededDAGOutputs(const ActionsDAG::NodeRawConstPtrs & outputs) const;

        /// What the step does not need of its child: the columns it neither reads nor passes on.
        [[nodiscard]] VectorWithMemoryTracking<size_t> unneededInputPositions() const;
    };

    [[nodiscard]] UnneededColumnsPlan analyzeUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const;

    BoundActions actions;
    bool parallelize_single_stream = false;
    bool can_compile_expressions = true;
};

}
