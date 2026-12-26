#pragma once

#include <Processors/QueryPlan/ITransformingStep.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/ActionsDAG.h>

namespace DB
{

class ExpressionTransform;
class JoiningTransform;

/// Calculates specified expression. See ExpressionTransform.
class ExpressionStep : public ITransformingStep
{
public:
    explicit ExpressionStep(SharedHeader input_header_, ActionsDAG actions_dag_);

    /// `output_header_` must be the header that `actions_dag_` computes from `input_header_`.
    ExpressionStep(SharedHeader input_header_, ActionsDAG actions_dag_, SharedHeader output_header_);

    /// Whether a header computed from `actions_dag` earlier can differ from a new evaluation.
    static bool headerCanChange(const ActionsDAG & actions_dag);

    ExpressionStep(const ExpressionStep & other)
        : ITransformingStep(other)
        , actions_dag(other.actions_dag.clone())
        , parallelize_single_stream(other.parallelize_single_stream)
        , can_compile_expressions(other.can_compile_expressions)
    {}

    [[nodiscard]] String getName() const override { return "Expression"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void describeActions(FormatSettings & settings) const override;

    ActionsDAG & getExpression() { return actions_dag; }
    [[nodiscard]] const ActionsDAG & getExpression() const { return actions_dag; }

    void disableCompilation() { can_compile_expressions = false; }

    void describeActions(JSONBuilder::JSONMap & map) const override;

    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    [[nodiscard]] bool hasCorrelatedExpressions() const override { return actions_dag.hasCorrelatedColumns(); }
    void decorrelateActions() { actions_dag.decorrelate(); }

    [[nodiscard]] bool supportsDataflowStatisticsCollection() const override { return true; }

    [[nodiscard]] bool canRemoveUnusedColumns() const override;
    RemoveUnusedColumnsResult removeUnusedColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions, const VectorWithMemoryTracking<PrunedInput> & inputs) override;

    [[nodiscard]] UnneededInputPositions getUnneededColumns(const VectorWithMemoryTracking<size_t> & unneeded_output_positions) const override;

    [[nodiscard]] VectorWithMemoryTracking<ColumnsToSubcolumns> getNeededSubcolumns(const ColumnsToSubcolumns & needed) const override;
    ReplacedColumns
    replaceColumnsWithSubcolumns(const ColumnsToSubcolumns & needed, const VectorWithMemoryTracking<ReplacedColumns> & replaced) override;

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

    ActionsDAG actions_dag;
    bool parallelize_single_stream = false;
    bool can_compile_expressions = true;
};

}
