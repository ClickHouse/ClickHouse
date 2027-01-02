#pragma once
#include <Columns/IColumn.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/ColumnNumbers.h>
#include <DataTypes/IDataType.h>
#include <Processors/Chunk.h>
#include <Processors/IProcessor.h>
#include <Common/PODArray.h>

#include <memory>
#include <pcg_random.hpp>

namespace DB
{

struct ScatterByPartitionTransform : IProcessor
{
    /// `hash_cast_types` (one entry per key, optional) selects a type to cast each key to
    /// before hashing. Casting is internal to routing; output rows are unchanged.
    /// `mix_hash` passes the CRC32 hash of the keys through `intHash64` before it selects the output. It is for rows that are
    /// hashed by the same keys again after the scatter. CRC32 is linear, so without the mix the rows of one output could share
    /// bits of the next CRC32 hash: another scatter would use few of its outputs, and a hash table few of its cells.
    /// `canonicalize_nans` hashes every NaN as one NaN for the keys of `canonicalizesKeyType`.
    ScatterByPartitionTransform(
        SharedHeader header,
        size_t output_size_,
        ColumnNumbers key_columns_,
        DataTypes hash_cast_types_ = {},
        bool mix_hash_ = false,
        bool canonicalize_nans = false);

    /// `Float32` or `Float64`, also inside `Nullable`.
    static bool canonicalizesKeyType(const IDataType & type);

    /// Round-robin mode: each input chunk goes whole to the next output in turn, starting
    /// at `start_bucket`. For distribution without a placement requirement.
    static std::shared_ptr<ScatterByPartitionTransform> createRoundRobin(SharedHeader header, size_t output_size_, size_t start_bucket);

    /// Random mode: every row goes to a uniformly random output (used to shuffle the rows in parallel).
    static std::shared_ptr<ScatterByPartitionTransform> createRandom(SharedHeader header, size_t output_size_);

    String getName() const override { return "ScatterByPartitionTransform"; }

    Status prepare() override;
    void work() override;

    bool requiresAllOutputsPushable() const override { return true; }

private:

    void generateOutputChunks();
    /// Hands the scattered chunks to the outputs. Returns true once all of them are handed over.
    bool pushOutputChunks();

    size_t output_size;
    ColumnNumbers key_columns;
    DataTypes hash_input_types;
    DataTypes hash_cast_types;
    bool mix_hash;
    /// One flag per key: hash its NaNs as one NaN. Empty without `canonicalize_nans`.
    VectorWithMemoryTracking<char> canonical_nan_keys;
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
};

}
