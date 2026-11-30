#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUExpressionCompiler.h>
#include <GPU/GPUMemory.h>
#include <GPU/GPUTypes.cuh>

#include <Core/Block_fwd.h>
#include <Core/Names.h>
#include <Processors/Chunk.h>
#include <Processors/QueryPlan/ITransformingStep.h>

#include <cuda/stream_ref>

#include <memory>
#include <optional>
#include <string_view>
#include <vector>

namespace DB
{

/** The rows that the steps of a plan on the GPU pass each other: the columns of the step's header on the device, of the
  * element types of `GPU::uploadTypeOrThrow`, and of a filter, the rows it keeps. The work that makes them is queued on
  * `stream`, and the memory they view is freed in its order once the chunk is gone.
  *
  * Between the processors of the steps, a chunk of no columns carries it in its chunk info, see `toChunk`.
  */
class GPUChunk
{
public:
    GPUChunk(std::shared_ptr<GPU::StreamPtr> stream_, size_t rows_);
    ~GPUChunk();

    GPUChunk(const GPUChunk &) = delete;
    GPUChunk & operator=(const GPUChunk &) = delete;

    cuda::stream_ref stream() const { return cuda::stream_ref{own_stream->get()}; }
    const std::shared_ptr<GPU::StreamPtr> & sharedStream() const { return own_stream; }
    size_t rows() const { return num_rows; }

    const std::vector<GPU::DeviceColumnView> & columns() const { return device_columns; }
    const GPU::DeviceColumnView & column(size_t position) const;
    void addColumn(const GPU::DeviceColumnView & column);

    /// The rows the columns keep: all of them, unless a filter left some out.
    GPU::DeviceBitmask kept() const { return kept_rows; }
    /// Once: a filter of a filter is one filter of both.
    void keep(GPU::DeviceBitmask kept);

    /// Keeps `memory`, which the columns or the mask view, until the chunk is gone, and frees it after what was held after it.
    void hold(std::shared_ptr<const void> memory);

    /// For the work queued on `to` from now on, which waits on the device for the work queued on the stream of the chunk
    /// until now. The stream of the chunk waits for `to` before it frees the memory. Once.
    void useOn(cuda::stream_ref to);

private:
    /// Outlives what is held, which is freed in its order.
    const std::shared_ptr<GPU::StreamPtr> own_stream;
    const size_t num_rows;
    std::vector<GPU::DeviceColumnView> device_columns;
    GPU::DeviceBitmask kept_rows;
    std::vector<std::shared_ptr<const void>> held;
    std::optional<cuda::stream_ref> used_on;
};

using GPUChunkPtr = std::shared_ptr<GPUChunk>;

/// An expression that a processor launches over the rows of chunks, whose kernel stays loaded until the streams of the
/// chunks are done with it: they are synchronized when it is gone.
class GPUExpressionLaunches
{
public:
    explicit GPUExpressionLaunches(GPU::CompiledGPUExpression compiled_) : compiled(std::move(compiled_)) { }
    ~GPUExpressionLaunches();

    GPUExpressionLaunches(const GPUExpressionLaunches &) = delete;
    GPUExpressionLaunches & operator=(const GPUExpressionLaunches &) = delete;

    /// Of the columns of `chunk` at `positions`, as the expression reads them, for a launch on the stream of `chunk`.
    std::vector<GPU::GPUExpressionInput> inputsOn(const GPUChunk & chunk, const std::vector<size_t> & positions);

    const GPU::GPUExpression & expression() const { return compiled.expression; }

private:
    const GPU::CompiledGPUExpression compiled;
    std::vector<std::shared_ptr<GPU::StreamPtr>> streams;
};

/// A chunk of no columns, which carries `chunk`.
Chunk toChunk(GPUChunkPtr chunk);

/// The rows on the device that `chunk` carries; `processor` takes them.
GPUChunkPtr extractGPUChunk(Chunk & chunk, std::string_view processor);

/// Of a step on the GPU: one that takes each stream on its own, a chunk after a chunk, keeps the streams and the order of
/// the rows; one that does not, as the lanes and the merges of `GPUAggregatingStep`, keeps neither.
ITransformingStep::Traits gpuStepTraits(bool per_stream, bool preserves_number_of_rows);

/// The header of the ports between the processors of the steps on the GPU, of no columns.
SharedHeader gpuPortHeader();

/// The positions of `names` in `header`, the input of `step`.
std::vector<size_t> positionsIn(const Block & header, const Names & names, std::string_view step);

}

#endif
