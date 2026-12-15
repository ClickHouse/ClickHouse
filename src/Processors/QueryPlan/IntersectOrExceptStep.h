#pragma once
#include <Interpreters/Context_fwd.h>
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>


namespace DB
{

class IntersectOrExceptStep : public IQueryPlanStep
{
public:
    using Operator = ASTSelectIntersectExceptQuery::Operator;

    /// max_threads is used to limit the number of threads for result pipeline.
    /// The settings of `join_rewrite_context_` decide whether the optimizer runs `INTERSECT ALL` or `EXCEPT ALL` as a
    /// join; without it, the optimizer keeps the step.
    IntersectOrExceptStep(SharedHeaders input_headers_, Operator operator_, size_t max_threads_, ContextPtr join_rewrite_context_);

    [[nodiscard]] String getName() const override { return "IntersectOrExcept"; }

    [[nodiscard]] Operator getOperator() const { return current_operator; }
    [[nodiscard]] size_t getMaxThreads() const { return max_threads; }
    [[nodiscard]] const ContextPtr & getJoinRewriteContext() const { return join_rewrite_context; }

    QueryPipelineBuilderPtr updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings & settings) override;

    void describePipeline(FormatSettings & settings) const override;

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    [[nodiscard]] bool isSerializable() const override { return true; }
    void serialize(Serialization & ctx) const override;
    static QueryPlanStepPtr deserialize(Deserialization & ctx);

private:
    void updateOutputHeader() override;

    Operator current_operator;
    size_t max_threads;
    ContextPtr join_rewrite_context;
};

}
