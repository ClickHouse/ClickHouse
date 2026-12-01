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

namespace GPU
{
class GPUUploadCheck;
}

/** The rows that the steps of a plan on the GPU pass each other: the columns of the step's header on the device, of the
  * element types of `GPU::uploadTypeOrThrow`, and of a filter, the mask of the rows it keeps. The work on them is queued
  * on `stream`, and the memory they view is freed in its order once the chunk is gone.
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

    cuda::stream_ref stream() const { return cuda::stream_ref{current_stream->get()}; }
    const std::shared_ptr<GPU::StreamPtr> & sharedStream() const { return current_stream; }
    size_t rows() const { return num_rows; }

    const std::vector<GPU::DeviceColumnView> & columns() const { return device_columns; }
    const GPU::DeviceColumnView & column(size_t position) const;
    void addColumn(const GPU::DeviceColumnView & column);

    /// The rows the columns keep: all of them, unless a filter masked some out.
    GPU::DeviceBitmask filterMask() const { return filter_mask; }
    /// Once: a filter of a filter is one filter of both. The columns keep all their rows, the mask tells which are kept.
    void applyFilter(GPU::DeviceBitmask mask);

    /// Keeps `memory`, which the columns or the mask view, until the chunk is gone, and frees it after what was held after it.
    void holdMemory(std::shared_ptr<const void> memory);

    using UploadChecks = std::vector<std::shared_ptr<const GPU::GPUUploadCheck>>;

    /// The check of the upload of the rows, or of those the rows were made of, which the device fills: see `checkUploads`.
    /// A step that makes rows of others, such as a `GROUP BY`, passes their checks on to its own.
    void addUploadCheck(std::shared_ptr<const GPU::GPUUploadCheck> check);
    void addUploadChecks(const UploadChecks & checks);
    void addUploadChecksOf(const GPUChunk & other) { addUploadChecks(other.upload_checks); }
    const UploadChecks & uploadChecks() const { return upload_checks; }
    /// Once the stream of the chunk is done, before the rows leave the device: throws unless the data they were read from
    /// is as it should be.
    void checkUploads() const;

    /// Makes `to` the stream of the chunk: the work queued on it from now on waits on the device for the work queued on the
    /// stream of the chunk until now, and the stream the chunk was made on waits for it before it frees the memory. Once.
    void switchStream(std::shared_ptr<GPU::StreamPtr> to);

private:
    /// The stream the chunk was made on, which outlives what is held, and the one it is on now.
    const std::shared_ptr<GPU::StreamPtr> allocation_stream;
    std::shared_ptr<GPU::StreamPtr> current_stream;
    const size_t num_rows;
    std::vector<GPU::DeviceColumnView> device_columns;
    GPU::DeviceBitmask filter_mask;
    std::vector<std::shared_ptr<const void>> held;
    UploadChecks upload_checks;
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
