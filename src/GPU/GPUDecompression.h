#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUMemory.h>
#include <GPU/GPUTypes.cuh>
#include <cuda/stream_ref>

#include <memory>
#include <vector>

namespace DB::GPU
{

class CompressedHostColumn;

/// What the device says of the blocks it expanded, in pinned memory of the host, which the device fills once it is done.
class DecompressionStatuses
{
public:
    /// Once the device is done with the stream they were expanded on: throws unless every block expanded as its header
    /// says.
    void check() const;

private:
    friend class DecompressionBatch;

    /// The blocks of a codec: the bytes each expands to, by its header, and what nvcomp says of them.
    struct Codec
    {
        std::vector<size_t> decompressed_bytes;
        /// The arguments of the call of nvcomp, which the device reads, and the bytes and the status of each block.
        PinnedBuffer arguments;
        PinnedBuffer results;
    };

    std::vector<Codec> codecs;
    /// For each block that Tensor Engine expands, a number other than 0 if it is corrupted.
    PinnedBuffer tensor_engine_failures;
};

/// Expands compressed columns on the device, on one stream: `add` sends the blocks of each column there, and `expand`
/// expands all of them at once, with a call of nvcomp per codec, and then one of Tensor Engine for the blocks of `ALP` and
/// `T64`, which may be what nvcomp expanded.
class DecompressionBatch
{
public:
    explicit DecompressionBatch(cuda::stream_ref stream);
    ~DecompressionBatch();

    /// Sends the blocks of `column` to the device, to expand to `destination`: `column.expandedBytes()` bytes of device
    /// memory of the stream. `column` is read by the device until the stream is done with what is queued there now.
    void add(const CompressedHostColumn & column, GPUElementType element_type, char * destination);

    /// Expands what was added, on the stream, and does not wait for it. The statuses are filled once the stream is done.
    DecompressionStatuses expand();

private:
    struct State;
    std::unique_ptr<State> state;
};

}

#endif
