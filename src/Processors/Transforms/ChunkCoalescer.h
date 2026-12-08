#pragma once

#include <Processors/Chunk.h>
#include <base/types.h>

namespace DB
{

/// Holds back the chunks that a filtering transform keeps, so that its consumer receives fewer and larger
/// chunks: a consumer that splits every chunk among its outputs, or a sort that merges one sorted run per
/// chunk, pays for every chunk it receives. The held chunks are due once they hold `min_rows` rows, or once
/// the transform consumed `MAX_INPUT_BLOCKS` times as many input rows since the last release. The second
/// bound keeps the delay of a held row finite while the input keeps flowing, even when the transform drops
/// almost every row, so the caller guarantees that its input keeps flowing or that its consumer waits for the
/// whole input anyway. A transform that keeps at least one input row in `MAX_INPUT_BLOCKS` releases chunks of
/// `min_rows` rows. Example: with `min_rows` 1000, a transform that keeps one row in 100 releases a chunk of
/// about 160 rows after every 16000 input rows.
class ChunkCoalescer
{
public:
    explicit ChunkCoalescer(UInt64 min_rows_) : min_rows(min_rows_) { }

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

    const UInt64 min_rows;
    Chunks chunks;
    UInt64 rows = 0;
    /// The input rows consumed since the last release.
    UInt64 input_rows = 0;
};

}
