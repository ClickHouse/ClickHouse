#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <optional>

namespace DB
{
/// What an idempotent producer has stored in one partition. It is in Keeper and changes in the same transaction as the table,
/// so every replica recognizes a repeated batch and a missing one, also after a failover.
struct KafkaProducerState
{
    /// Clients have at most this many requests in flight, so they do not repeat older batches.
    static constexpr size_t max_batches = 5;

    struct Batch
    {
        Int32 sequence;
        Int32 count;
        Int64 offset;
        /// Not stored yet. The offset is relative to its block.
        bool is_new = false;
    };

    struct Verdict
    {
        Int16 error = 0;
        /// The batch is a duplicate.
        std::optional<Batch> stored;
    };

    /// Of the node in Keeper. -1 if there is none.
    Int32 version = -1;
    Int16 epoch = -1;
    /// The sequence of the next batch.
    Int32 next = 0;
    /// Oldest first.
    VectorWithMemoryTracking<Batch> batches;

    Verdict check(Int16 batch_epoch, Int32 sequence, Int32 count) const;
    /// Requires a successful check.
    void add(Int16 batch_epoch, Int32 sequence, Int32 count, Int64 relative_offset);
    /// Forgets the batches from this one on, because they were not stored in the end. The producer repeats them.
    void withdrawFrom(size_t index);
    /// Makes the offsets of new batches absolute.
    void commit(Int64 block_offset);

    /// `block_offset` is for new batches.
    String serialize(Int64 block_offset) const;
    static KafkaProducerState parse(const String & data, Int32 version);
};
}
