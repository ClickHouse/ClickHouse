#pragma once

#include <Core/Block.h>
#include <Core/Block_fwd.h>
#include <Processors/Chunk.h>
#include <Common/DequeWithMemoryTracking.h>

#include <vector>

namespace DB
{

struct ChunkWithOffsetAndLength
{
    explicit ChunkWithOffsetAndLength(Chunk chunk_, size_t offset_, size_t length_)
        : chunk(std::move(chunk_))
        , offset(offset_)
        , length(length_)
        {}

    Chunk chunk;
    size_t offset = 0;
    size_t length = 0;
};

using ChunksWithOffsetsAndLengths = std::vector<ChunkWithOffsetAndLength>;

class ChunksToSquash : public ChunkInfoCloneable<ChunksToSquash>
{

public:
    ChunksToSquash() = default;
    ChunksToSquash(const ChunksToSquash & other)
    {
        data.reserve(other.data.size());
        for (const auto & elem: other.data)
           data.emplace_back(elem.chunk.clone(), elem.offset, elem.length);
    }

    ChunksWithOffsetsAndLengths data = {};
};

/** Merging consecutive passed blocks to specified minimum size.
  *
  * (But if one of input blocks has already at least specified size,
  *  then don't merge it with neighbours, even if neighbours are small.)
  *
  * Used to prepare blocks to adequate size for INSERT queries,
  *  because such storages as Memory, StripeLog, Log, TinyLog...
  *  store or compress data in blocks exactly as passed to it,
  *  and blocks of small size are not efficient.
  *
  * Order of data is kept.
  */

class Squashing
{
public:
    explicit Squashing(SharedHeader header_, size_t min_block_size_rows_, size_t min_block_size_bytes_,
                        size_t max_block_size_rows_ = 0, size_t max_block_size_bytes_ = 0, bool squash_with_strict_limits_ = false);
    Squashing(Squashing && other) = default;

    /// Measures the chunk before adding it, sampling replicated columns at most once.
    struct Input
    {
        enum class ReplicatedBytes
        {
            Estimate,
            Exact,
            Stored,
        };

        struct Sizing
        {
            ReplicatedBytes replicated_bytes = ReplicatedBytes::Estimate;
            bool need_output_bytes = true;
        };

        explicit Input(Chunk && chunk_) : Input(std::move(chunk_), {}) {}
        Input(Chunk && chunk_, Sizing sizing);

        Chunk chunk;

        /// The minimum counts replicated rows at their expanded size for `INSERT`.
        /// A join can count the stored values and indexes instead.
        size_t bytes = 0;

        /// When requested, the output estimate expands both replicated and constant columns.
        /// Otherwise it stays zero.
        size_t output_bytes = 0;
    };

    void add(Input && input);
    void add(Chunk && chunk);
    bool canGenerate();
    Chunk generate(bool flush_if_enough_size = false);
    static Chunk squash(Chunk && input_chunk, SharedHeader header);

    /// Concatenate complete chunks in input order, discarding their `ChunkInfo`. This is for consumers
    /// whose output no longer represents the source chunks, such as sorting or lazy materialization.
    static Chunk squashWithoutChunkInfo(Chunks && input_chunks);

    Chunk flush();

    [[nodiscard]] bool empty() const { return !accumulated; }
    /// Rows added but not yet generated.
    [[nodiscard]] size_t getRows() const { return accumulated.getRows() + pending.getRows(); }
    void setHeader(const Block & header_) { header = std::make_shared<const Block>(header_); }
    [[nodiscard]] const SharedHeader & getHeader() const { return header; }

private:

    class AccumulatedChunks
    {
    public:
        explicit operator bool () const { return !data.empty(); }
        [[nodiscard]] bool empty() const { return data.empty(); }
        [[nodiscard]] size_t getRows() const { return rows; }
        [[nodiscard]] size_t getBytes() const { return bytes; }
        void append(Chunk && chunk, size_t bytes_to_add);
        void append(Chunk && chunk, size_t rows_to_add, size_t bytes_to_add, size_t offset);

        ChunksWithOffsetsAndLengths extract();

    private:

        ChunksWithOffsetsAndLengths data;
        size_t rows = 0;
        size_t bytes = 0;
    };

    class PendingQueue
    {
        struct ConsumeResult
        {
            Chunk chunk;
            size_t rows;
            size_t bytes;
            size_t offset;
        };

    public:
        struct ConsumptionPlan
        {
            size_t rows = 0;
            size_t bytes = 0;
        };

        explicit PendingQueue(bool strict_limits_ = false) : strict_limits(strict_limits_) {}

        [[nodiscard]] size_t getRows() const { return total_rows - offset_first; }
        [[nodiscard]] size_t getBytes() const;
        [[nodiscard]] const Chunk & peekFront() const { return chunks.front().chunk; }
        [[nodiscard]] Input pullFront();
        void dropFront();
        void pushBack(Input && input);
        [[nodiscard]] size_t getOffset() const { return offset_first; }
        [[nodiscard]] bool empty() const { return chunks.empty(); }
        static ConsumptionPlan calculateConsumable(const Input & chunk, size_t offset, size_t max_rows, size_t max_bytes);
        ConsumeResult consumeUpTo(size_t rows_budget);
        [[nodiscard]] ConsumptionPlan planConsumption(size_t max_rows, size_t max_bytes, size_t min_rows, size_t min_bytes) const;

    private:

        DequeWithMemoryTracking<Input> chunks;
        size_t total_rows = 0;
        size_t total_bytes = 0;
        size_t offset_first = 0;
        bool strict_limits = false;
    };

    AccumulatedChunks accumulated;
    PendingQueue  pending;
    SharedHeader header;

    const size_t min_block_size_rows;
    const size_t min_block_size_bytes;
    const size_t max_block_size_rows;
    const size_t max_block_size_bytes;

    /// When true, blocks are generated with both min and max size bounds enforced.
    /// Strict mode requires the canGenerate:
    ///     1. canGenerate pre-computes the exact row budget
    //      2. generate consumes it.
    /// Calling generate without a prior canGenerate is not supported in strict mode.
    const bool squash_with_strict_limits;
    size_t planned_generate_rows = 0;

    Chunk generateUsingStrictBounds();
    Chunk generateUsingOneMinBound(bool flush_if_enough_size);

    [[nodiscard]] bool oneMinReached() const;
    [[nodiscard]] bool oneMinReached(size_t rows, size_t bytes) const;
    [[nodiscard]] bool allMinReached() const;
    [[nodiscard]] bool allMinReached(size_t rows, size_t bytes) const;
    [[nodiscard]] bool oneMaxReached() const;
    [[nodiscard]] bool oneMaxReached(size_t rows, size_t bytes) const;

    static Chunk squash(ChunksWithOffsetsAndLengths && input_data, Chunk::ChunkInfoCollection && infos, SharedHeader header);
    static Chunk squash(ChunksWithOffsetsAndLengths && input_data);

    Chunk convertToChunk();
};

}
