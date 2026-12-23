#pragma once
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

class IntersectOrExceptStep : public IQueryPlanStep
{
public:
    using Operator = ASTSelectIntersectExceptQuery::Operator;

    /// max_threads is used to limit the number of threads for result pipeline.
    /// Inputs with different headers throw `header_mismatch_error_code` here (e.g. `INCORRECT_DATA` for a plan from a
    /// client); a later update of the inputs throws `LOGICAL_ERROR`.
    IntersectOrExceptStep(
        SharedHeaders input_headers_,
        Operator operator_,
        size_t max_threads_ = 0,
        int header_mismatch_error_code = ErrorCodes::LOGICAL_ERROR);

    [[nodiscard]] String getName() const override { return "IntersectOrExcept"; }

    [[nodiscard]] Operator getOperator() const { return current_operator; }
    [[nodiscard]] size_t getMaxThreads() const { return max_threads; }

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
};

}
