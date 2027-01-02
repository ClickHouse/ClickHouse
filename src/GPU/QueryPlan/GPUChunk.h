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
  * element types of `GPU::uploadTypeOrThrow`, and of a filter, the mask of the rows it keeps. The work on them is queued
  * on `stream`, and the memory they view is freed in its order once the chunk is gone.
  *
  * Between the processors of the steps, a chunk of no columns carries it in its chunk info, see `toChunk`.
  */
class GPUChunk;
using GPUChunkPtr = std::shared_ptr<GPUChunk>;

class GPUChunk : public std::enable_shared_from_this<GPUChunk>
{
public:
    GPUChunk() = default;
    GPUChunk(GPU::StreamPtr stream_, size_t rows_);
    ~GPUChunk();

    GPUChunk(const GPUChunk &) = delete;
    GPUChunk & operator=(const GPUChunk &) = delete;

    GPUChunk(GPUChunk && other) noexcept;
    GPUChunk & operator=(GPUChunk && other) noexcept;

    cuda::stream_ref stream() const { return cuda::stream_ref{current_stream.get()}; }
    const GPU::StreamPtr & sharedStream() const { return current_stream; }
    size_t rows() const { return num_rows; }

    const std::vector<GPU::DeviceColumnView> & columns() const { return device_columns; }
    const GPU::DeviceColumnView & column(size_t position) const;
    /// A column of the rows, of the memory that `memory` holds: kept until the chunk is gone, as a `ColumnPtr` on the CPU.
    void addColumn(const GPU::DeviceColumnView & column, std::shared_ptr<const void> memory);

    /// The rows the columns keep: all of them, unless a filter masked some out.
    GPU::DeviceBitmask filterMask() const { return filter_mask; }
    /// Once: a filter of a filter is one filter of both. The columns keep all their rows, the mask, of the memory that
    /// `memory` holds, tells which are kept.
    void applyFilter(GPU::DeviceBitmask mask, std::shared_ptr<const void> memory);
    /// The rows the mask keeps, compacted into a chunk of their own on the stream of this one, which it holds; none if it
    /// keeps none. The stream is waited for, to count the rows.
    GPUChunkPtr filtered() const;


    /// Makes `to` the stream of the chunk: the work queued on it from now on waits on the device for the work queued on the
    /// stream of the chunk until now, and the stream the chunk was made on waits for it before it frees the memory. Once.
    void switchStream(GPU::StreamPtr to);

    bool empty() const { return num_rows == 0; }

private:
    void releaseMemory() noexcept;

    /// The stream the chunk was made on, which outlives the memory of its columns, and the one it is on now.
    GPU::StreamPtr allocation_stream;
    GPU::StreamPtr current_stream;
    size_t num_rows = 0;
    std::vector<GPU::DeviceColumnView> device_columns;
    GPU::DeviceBitmask filter_mask;
    /// Of the columns and the mask: what holds the memory they view, freed in the order of the stream the chunk was made on.
    std::vector<std::shared_ptr<const void>> memory_of_columns;
};

/// An expression that a processor evaluates over the rows of chunks, its kernel loaded until the streams of the chunks are
/// done with it: they are synchronized when it is gone.
class LoadedGPUExpression
{
public:
    explicit LoadedGPUExpression(GPU::CompiledGPUExpression compiled_) : compiled(std::move(compiled_)) { }
    ~LoadedGPUExpression();

    LoadedGPUExpression(const LoadedGPUExpression &) = delete;
    LoadedGPUExpression & operator=(const LoadedGPUExpression &) = delete;

    /// Of the columns of `chunk` at `positions`, as the expression reads them, to evaluate it on the stream of `chunk`.
    std::vector<GPU::GPUExpressionInput> inputsOn(const GPUChunk & chunk, const std::vector<size_t> & positions);

    const GPU::GPUExpression & expression() const { return compiled.expression; }

private:
    const GPU::CompiledGPUExpression compiled;
    std::vector<GPU::StreamPtr> streams;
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

Names namesOf(const std::vector<NameAndTypePair> & columns);

}

#endif
