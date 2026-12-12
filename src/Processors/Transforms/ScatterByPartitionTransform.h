#pragma once
#include <Columns/IColumn.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/ColumnNumbers.h>
#include <DataTypes/IDataType.h>
#include <Processors/Chunk.h>
#include <Processors/IProcessor.h>
#include <Processors/Transforms/ChunkCoalescer.h>
#include <Processors/Transforms/RecentKeysFilterWindow.h>
#include <Common/PODArray.h>

#include <memory>
#include <optional>
#include <pcg_random.hpp>

namespace DB
{

class RecentKeysFilter;

struct ScatterByPartitionTransform : IProcessor
{
    /// `hash_cast_types` (one entry per key, optional) selects a type to cast each key to
    /// before hashing. Casting is internal to routing; output rows are unchanged.
    ScatterByPartitionTransform(SharedHeader header, size_t output_size_, ColumnNumbers key_columns_, DataTypes hash_cast_types_ = {});
    ~ScatterByPartitionTransform() override;

    /// Round-robin mode: each input chunk goes whole to the next output in turn, starting
    /// at `start_bucket`. For distribution without a placement requirement.
    static std::shared_ptr<ScatterByPartitionTransform> createRoundRobin(SharedHeader header, size_t output_size_, size_t start_bucket);

    /// Random mode: every row goes to a uniformly random output (used to shuffle the rows in parallel).
    static std::shared_ptr<ScatterByPartitionTransform> createRandom(SharedHeader header, size_t output_size_);

    /// Hash mode for a consumer that keeps only some rows of every key. A `window` describes them:
    /// `LIMIT n OFFSET m BY` keeps the first `m + n` rows, in the order of arrival or, after a sort, in the
    /// sort order. When a `RecentKeysFilter` supports the keys and the window, it drops the rows that the
    /// consumer does not need. A `coalesce_` with nonzero rows holds the kept rows back until they reach it
    /// (see `ChunkCoalescer`, whose guarantee the caller gives) and scatters them together. The scatter
    /// cuts every chunk into a piece per output, and a step that drops rows in front of the scatter makes the
    /// chunks smaller, so the outputs would otherwise receive many small pieces, each with its own cost in
    /// the consumer: a sort merges one sorted run per piece.
    static std::shared_ptr<ScatterByPartitionTransform> createForGroupLimit(
        SharedHeader header,
        size_t output_size_,
        ColumnNumbers key_columns_,
        const std::optional<RecentKeysFilterWindow> & window,
        ChunkCoalescer::Target coalesce_);

    String getName() const override { return "ScatterByPartitionTransform"; }

    Status prepare() override;
    void work() override;

    bool requiresAllOutputsPushable() const override { return true; }

private:

    void generateOutputChunks();
    /// Scatters the rows of `columns` among the outputs by their hashes.
    void scatterRows(const Columns & columns, const UInt32 * row_hashes, size_t num_rows);
    /// The scatter of `createForGroupLimit`: drops the rows of `columns` that the consumer does not need, and
    /// scatters the others or holds them back. Such a consumer never receives aggregated chunks, so no chunk
    /// info is passed on.
    void scatterRowsForGroupLimit(const Columns & columns, size_t num_rows);
    /// Scatters the held back rows among the outputs. The caller guarantees that rows are held.
    void releaseHeldRows();
    /// Hands the scattered chunks to the outputs. Returns true once all of them are handed over.
    bool pushOutputChunks();

    size_t output_size;
    ColumnNumbers key_columns;
    DataTypes hash_input_types;
    DataTypes hash_cast_types;
    /// When set, chunks are routed round-robin starting from this output instead of by key hash.
    std::optional<size_t> round_robin_bucket;
    /// When set, every row goes to a random output.
    std::unique_ptr<pcg64> random_generator;

    bool has_output_chunks = false;
    VectorWithMemoryTracking<char> was_output_processed;
    Chunk chunk;

    PaddedPODArray<UInt32> hash;
    IColumn::Selector selector;
    Chunks output_chunks;

    /// Drops the rows that the consumer does not need; null when every row passes. `keep_mask` holds its
    /// answers for the last block.
    std::unique_ptr<RecentKeysFilter> recent_keys_filter;
    IColumn::Filter keep_mask;

    /// The rows that `createForGroupLimit` holds back, and their hashes; absent when the kept rows go out at
    /// once.
    std::optional<ChunkCoalescer> coalescer;
    PaddedPODArray<UInt32> held_hashes;
    /// The input finished, and the held back rows go to the outputs before the outputs finish.
    bool flush_at_end = false;
    /// The held back rows went to the outputs ahead of the rowless chunk with a `ChunkInfo` in `chunk`, which
    /// follows them.
    bool chunk_waits_for_flush = false;
};

}
