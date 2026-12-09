#pragma once

#include <Processors/ISimpleTransform.h>
#include <Processors/Transforms/ChunkCoalescer.h>

#include <optional>

namespace DB
{

/// An `ISimpleTransform` that drops rows, and can hold back the rows that it keeps (see `ChunkCoalescer`), so
/// that its consumer receives fewer and larger chunks. The held rows go out when they are due, when the input
/// ends or stops, and ahead of a chunk with a `ChunkInfo`. Such a chunk is not held: its info can carry
/// metadata for the consumer (for example the watermarks of a streaming read, also in rowless marker chunks),
/// which joining chunks would lose, so it is filtered and passed on alone. A rowless marker chunk goes
/// through with its info. A filter that drops all rows of a chunk and leaves no columns, as
/// `LimitBySortedStreamTransform` does, lets `ISimpleTransform` skip the chunk with its info, as it skips
/// every empty chunk.
class ICoalescingFilterTransform : public ISimpleTransform
{
public:
    /// A `coalesce` with nonzero rows holds the kept rows back until they reach it, or until enough input
    /// rows were consumed since the last output (see `ChunkCoalescer`, whose guarantee the caller gives).
    ICoalescingFilterTransform(SharedHeader header, ChunkCoalescer::Target coalesce);

    Status prepare() override;

protected:
    /// Drops rows of `chunk`. When the transform holds rows back, it attaches no `ChunkInfo`, which joining
    /// the chunks would lose.
    virtual void filter(Chunk & chunk) = 0;

    /// Whether the held rows go out after the current chunk although they are not due. By default, once the
    /// transform stopped reading, because no later chunk carries them out.
    virtual bool mustReleaseHeldRows() const { return no_more_data_needed; }

    void transform(Chunk & input_chunk, Chunk & output_chunk) final;
    void transform(Chunk & chunk) final;
    bool needInputData() const final { return !forward_input_after_release; }

private:
    /// Absent when the kept rows go out at once.
    std::optional<ChunkCoalescer> coalescer;
    /// The held rows went out ahead of an input chunk with a `ChunkInfo`, which is filtered next.
    bool forward_input_after_release = false;
};

}
