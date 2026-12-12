#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Core/Block_fwd.h>
#include <Processors/Chunk.h>
#include <base/types.h>

#include <utility>

namespace DB
{

/// Holds back the chunks that a filtering transform keeps, so that its consumer receives fewer and larger
/// chunks: a consumer that splits every chunk among its outputs, or a sort that merges one sorted run per
/// chunk, pays for every chunk it receives. The held chunks are due once they hold the rows or the bytes of
/// their `Target`, or once the transform consumed `MAX_INPUT_BLOCKS` times as many input rows as the target
/// since the last release. The bound on the bytes keeps wide rows from piling up: 65409 rows of 1 KiB would
/// hold 64 MiB. The bound on the input rows keeps the delay of a held row finite while the input keeps
/// flowing, even when the transform drops almost every row, so the caller guarantees that its input keeps
/// flowing or that its consumer waits for the whole input anyway. A transform that keeps at least one input
/// row in `MAX_INPUT_BLOCKS` releases chunks of the target size. Example: with a target of 1000 rows, a
/// transform that keeps one row in 100 releases a chunk of about 160 rows after every 16000 input rows.
/// A column that is constant in the header stays constant in the released chunks, because joining it would
/// copy its value into every row: 8192 rows of a 100 KB constant would take 800 MB.
class ChunkCoalescer
{
public:
    /// The size of the chunks that the coalescer releases, as a read sizes its blocks by `max_block_size`
    /// and `preferred_block_size_bytes`. Zero `rows` hold nothing back, and zero `bytes` set no bound.
    struct Target
    {
        UInt64 rows = 0;
        UInt64 bytes = 0;
    };

    /// The caller guarantees a nonzero `target_.rows`, and that every chunk has the columns of `header`, with
    /// the values of `header` in its constant columns, as every chunk of a stream with that header does.
    ChunkCoalescer(const Block & header, Target target_);

    /// Holds the rows of `chunk`, which the transform kept from `input_rows` input rows, and returns whether
    /// the held chunks are due. A chunk without rows only counts its input rows. The caller guarantees that
    /// `chunk` has no chunk infos, which joining the chunks would lose.
    bool add(Chunk chunk, UInt64 input_rows);

    [[nodiscard]] bool empty() const { return chunks.empty(); }

    /// Returns the held chunks as one chunk, with their rows in the order of arrival, and starts counting the
    /// input rows again. The caller guarantees that a chunk is held.
    Chunk release();

private:
    static constexpr UInt64 MAX_INPUT_BLOCKS = 16;

    const Target target;
    /// The columns that are constant in the header, with their positions in ascending order. `release` leaves
    /// them out of the join and resizes them to the joined rows.
    VectorWithMemoryTracking<std::pair<size_t, ColumnPtr>> constants;
    Chunks chunks;
    UInt64 rows = 0;
    UInt64 bytes = 0;
    /// The input rows consumed since the last release.
    UInt64 input_rows = 0;
};

}
