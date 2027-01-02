#pragma once

#include "config.h"

#if USE_GPU

#include <Processors/QueryPlan/IQueryPlanStep.h>

#include <memory>

namespace DB
{

class TableJoin;

class GPUJoinStep : public IQueryPlanStep
{
public:
    GPUJoinStep(
        SharedHeader left_header_,
        SharedHeader right_header_,
        std::shared_ptr<const TableJoin> table_join_,
        SharedHeader output_header_);

    String getName() const override { return "GPUJoin"; }

    QueryPipelineBuilderPtr updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings & settings) override;

    void describePipeline(FormatSettings & settings) const override;

    void describeActions(FormatSettings & settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

private:
    void updateOutputHeader() override { }

    const std::shared_ptr<const TableJoin> table_join;
};

}

#endif
