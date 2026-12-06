#pragma once

#include <Processors/QueryPlan/ISourceStep.h>
#include <Processors/QueryPlan/ITransformingStep.h>

namespace DB
{

/// The two ends of the result of a common subplan of decorrelated subqueries in a distributed plan. They
/// take the place of `SaveSubqueryResultToBufferStep` and `ReadFromCommonBufferStep` of a local plan: the
/// result goes to files in object storage instead of a buffer in memory. The plan cutter replaces the
/// writer with the send side of a `Persisted` exchange and each reader with its receive side, so the
/// stages that read the result start only after it is complete. Neither step builds a pipeline.

/// Passes its input to its parent and marks it as the result `result_id`. The parent reads the result
/// from the files as every reader does.
class SaveSubqueryResultToFilesStep : public ITransformingStep
{
public:
    SaveSubqueryResultToFilesStep(const SharedHeader & header_, size_t result_id_);

    SaveSubqueryResultToFilesStep(const SaveSubqueryResultToFilesStep &) = default;

    [[nodiscard]] String getName() const override { return "SaveSubqueryResultToFiles"; }

    void transformPipeline(QueryPipelineBuilder &, const BuildQueryPipelineSettings &) override;

    void updateOutputHeader() override { output_header = input_headers.front(); }

    [[nodiscard]] QueryPlanStepPtr clone() const override { return std::make_unique<SaveSubqueryResultToFilesStep>(*this); }

    void describeActions(FormatSettings & settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

    [[nodiscard]] size_t getResultId() const { return result_id; }

    /// The number of file buckets the result is split into, which is the number of tasks of each reader.
    /// Zero until the optimizer chooses it.
    [[nodiscard]] size_t getBucketCount() const { return bucket_count; }
    void setBucketCount(size_t bucket_count_) { bucket_count = bucket_count_; }

private:
    size_t result_id;
    size_t bucket_count = 0;
};

/// Reads the result `result_id` with the full header of its writer.
class ReadFromSubqueryResultFilesStep : public ISourceStep
{
public:
    ReadFromSubqueryResultFilesStep(const SharedHeader & header_, size_t result_id_);

    ReadFromSubqueryResultFilesStep(const ReadFromSubqueryResultFilesStep &) = default;

    [[nodiscard]] String getName() const override { return "ReadFromSubqueryResultFiles"; }

    void initializePipeline(QueryPipelineBuilder &, const BuildQueryPipelineSettings &) override;

    [[nodiscard]] QueryPlanStepPtr clone() const override { return std::make_unique<ReadFromSubqueryResultFilesStep>(*this); }

    void describeActions(FormatSettings & settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

    [[nodiscard]] size_t getResultId() const { return result_id; }

    [[nodiscard]] size_t getBucketCount() const { return bucket_count; }
    void setBucketCount(size_t bucket_count_) { bucket_count = bucket_count_; }

private:
    size_t result_id;
    size_t bucket_count = 0;
};

}
