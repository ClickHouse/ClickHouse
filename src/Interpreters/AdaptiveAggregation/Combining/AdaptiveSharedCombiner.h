#pragma once

#include <memory>

#include <Common/PODArray.h>
#include <Common/SharedMutex.h>

namespace DB
{

struct AdaptiveAggregationProducer;
struct AdaptiveRowSelection;

/// Combines the misses of all producers after each has combined runs and tried its partition tails.
/// A sample estimates how often a shared lookup would save a record. Once enabled, the combiner
/// measures actual savings and returns to sampling when too few lookups save a record.
///
/// Only batches with closed tails participate. No producer can replace a record of such a batch or
/// change its count. The table can therefore remember where the writer put a count and add more rows
/// to it before the records go to disk or to the merge.
class AdaptiveSharedCombiner
{
public:
    AdaptiveSharedCombiner(size_t producers_, size_t spill_threshold);
    ~AdaptiveSharedCombiner();

    /// The writer records the positions of a counted batch. A table can retire during the write, so
    /// only the generation that requested these positions can take them.
    class PendingCounts
    {
        friend class AdaptiveSharedCombiner;

        PaddedPODArray<char *> positions;
        PaddedPODArray<UInt32> slots;
        UInt64 generation = 0;
    };

    /// Filters a batch of fixed-width keys after the closed tails have watched it. Returns where
    /// the writer should put the positions of the retained records, or null without pending counts.
    [[nodiscard]] char ** combine(
        AdaptiveAggregationProducer & producer, size_t key_size, const AdaptiveRowSelection * selection, bool simple_count);

    /// Makes the counts of the written records available to other producers.
    void publish(const PendingCounts & batch, size_t count_offset);

    /// Applies outstanding counts and forgets all record positions. The caller does this before
    /// reading or freeing any of the producers' records.
    void reset();

private:
    struct Table;

    /// The caller holds the exclusive lock, so all producers have stopped using this table.
    void discardTable();

    const size_t producers;
    const size_t spill_share;
    SharedMutex mutex;
    std::unique_ptr<Table> table;
    UInt64 generation = 0;
};

}
