#pragma once

#include <Processors/QueryPlan/ITransformingStep.h>

#include <DataTypes/DataTypePtr_fwd.h>

#include <Common/MonotonicClock.h>

namespace DB
{

/// Gives the rows of a partition of a `PROCTIME` stream their time attribute, and the partition its watermark.
class StampProcessingTimeStep : public ITransformingStep
{
    void updateOutputHeader() override;

public:
    StampProcessingTimeStep(SharedHeader input_header_, String partition_id_, DataTypePtr time_attribute_type_, const MonotonicClock & clock_);

    [[nodiscard]] String getName() const override { return "StampProcessingTime"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;
    [[nodiscard]] QueryPlanStepPtr clone() const override;

private:
    const String partition_id;
    const DataTypePtr time_attribute_type;
    const MonotonicClock & clock;
};

}
