#pragma once
#include <Processors/QueryPlan/ITransformingStep.h>
#include <QueryPipeline/SizeLimits.h>

namespace DB
{

/// Executes OFFSET (without LIMIT). See OffsetTransform.
class OffsetStep : public ITransformingStep
{
public:
    OffsetStep(const SharedHeader & input_header_, size_t offset_);

    [[nodiscard]] String getName() const override { return "Offset"; }

    /// Used by the read-in-order OFFSET-skip optimization to reduce the offset by the rows skipped on read.
    void setOffset(size_t offset_) { offset = offset_; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    /// `OFFSET` skips a prefix of the whole result and cannot be evaluated per replica, so it runs on
    /// the initiator; where the planner does put one on a shard (under a negative limit) it is never the
    /// topmost replica step.
    [[nodiscard]] bool supportsDataflowStatisticsCollection() const override { return true; }

    [[nodiscard]] size_t getOffset() const { return offset; }

    [[nodiscard]] VectorWithMemoryTracking<ColumnsToSubcolumns> getNeededSubcolumns(const ColumnsToSubcolumns & needed) const override { return {needed}; }

private:
    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }

    size_t offset;
};

}
