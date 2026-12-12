#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUExpressionCompiler.h>

#include <Processors/QueryPlan/ITransformingStep.h>

namespace DB
{

/// A predicate the device evaluates, as `GPUFilterStep` takes it: of the columns of its input, by their names.
class GPUFilter
{
public:
    /// The predicate `filter_column_name` of `dag`, or none if the device does not evaluate it, with why in `refusal`.
    static std::optional<GPUFilter> compile(const ActionsDAG & dag, const String & filter_column_name, String & refusal);

    /// The columns the predicate reads.
    const std::vector<NameAndTypePair> & columns() const { return predicate.columns; }

    /// Whether `input` has each of the columns the predicate reads, of its type.
    bool isOver(const Block & input) const;

private:
    friend class GPUFilterStep;

    GPUFilter(GPU::CompiledGPUExpression predicate_, String description_);

    GPU::CompiledGPUExpression predicate;
    /// The predicate as the plan names it.
    String description;
};

/// The rows on the device for which a predicate the device evaluates is true, as `FilterStep` on the CPU: of the columns of
/// its input, which the predicate reads by their names.
///
/// It only masks the rows: those it leaves out stay in the columns, out of the mask of the rows they keep, see
/// `GPUChunk::filterMask`, until what takes them leaves them out, a `GPUAggregatingStep` as it groups them and
/// `GPUToHostStep` by compacting them, so that rows are copied only where they have to be dense.
class GPUFilterStep : public ITransformingStep
{
public:
    GPUFilterStep(SharedHeader input_header_, GPUFilter filter_);

    String getName() const override { return "GPUFilter"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void describeActions(FormatSettings & format_settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

private:
    void updateOutputHeader() override { output_header = input_headers.front(); }

    const GPUFilter filter;
};

}

#endif
