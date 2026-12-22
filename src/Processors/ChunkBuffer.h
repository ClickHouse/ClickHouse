#pragma once

#include <Processors/Chunk.h>
#include <base/defines.h>

#include <mutex>
#include <Common/MapWithMemoryTracking.h>
#include <Common/QueueWithMemoryTracking.h>
#include <Core/UUID.h>

namespace DB
{

namespace ErrorCodes
{

extern const int LOGICAL_ERROR;
extern const int NOT_IMPLEMENTED;

}

/** A thread-safe buffer for storing chunks from multiple inputs.
  * Inputs can append chunks to the buffer, and once all inputs are finished,
  * chunks can be extracted from the buffer. Implements a simple producer-consumer pattern.
  * Used to implement common subplan step result buffering.
  */
struct ChunkBuffer
{
    void append(Chunk && chunk)
    {
        std::lock_guard lock(mutex);
        chunks.push(std::move(chunk));
    }

    Chunk extractNext()
    {
        std::lock_guard lock(mutex);

        if (!isReady())
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Trying to extract chunk from ChunkBuffer before all inputs are finished (unfinished inputs: {})",
                unfinished_inputs);

        /// A part of the rows would be a wrong result for the step that reads the buffer.
        if (!has_all_rows)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "The saved rows of a subplan cannot be read, because the step that saves them was stopped before the end "
                "of its input, for example by a `LIMIT` above it");

        if (chunks.empty())
            return {};

        Chunk chunk = std::move(chunks.front());
        chunks.pop();
        return chunk;
    }

    void onInputFinish()
    {
        std::lock_guard lock(mutex);
        chassert(unfinished_inputs > 0);
        --unfinished_inputs;
    }

    /// An input was stopped before the end of its rows, so the buffer has only a part of them.
    void onInputStoppedBeforeEnd()
    {
        std::lock_guard lock(mutex);
        has_all_rows = false;
    }

    [[nodiscard]] bool isReady() const { return unfinished_inputs == 0; }

    void setInputsNumber(size_t num) { unfinished_inputs = num; }

private:
    std::mutex mutex;
    QueueWithMemoryTracking<Chunk> chunks;
    size_t unfinished_inputs = 1; /// Initialized to 1 to avoid being ready before setting the actual number of inputs
    bool has_all_rows = true;
};

using ChunkBufferPtr = std::shared_ptr<ChunkBuffer>;

/// The buffers of the pipeline of one query plan, by id. The step that saves rows to a buffer and the step that
/// reads them have the id of the buffer, and each of them takes the buffer from here when the pipeline is built.
/// The step that asks first makes the buffer. One thread builds a pipeline, so there is no lock.
class ChunkBufferLookup
{
public:
    ChunkBufferPtr getOrCreate(const UUID & id)
    {
        auto & buffer = buffers[id];
        if (!buffer)
            buffer = std::make_shared<ChunkBuffer>();
        return buffer;
    }

private:
    MapWithMemoryTracking<UUID, ChunkBufferPtr> buffers;
};

using ChunkBufferLookupPtr = std::shared_ptr<ChunkBufferLookup>;

}
