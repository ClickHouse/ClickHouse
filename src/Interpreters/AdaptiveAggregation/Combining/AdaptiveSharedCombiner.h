#pragma once

#include <memory>
#include <span>
#include <type_traits>

#include <Common/PODArray.h>
#include <Common/SharedMutex.h>

namespace DB
{

struct AdaptiveAggregationProducer;
struct AdaptiveRowSelection;
struct AggregationSettings;

/// Combines the misses of all producers after each has combined runs and tried its partition tails.
/// One sample estimates how often a shared lookup would save a record and whether to divide the
/// table among groups of producers. Once enabled, the combiner measures actual savings across
/// all groups and returns to sampling when too few lookups save a record.
///
/// Sampling leaves the partition tails intact. Once the table filters a batch, the producer gives
/// up its mutable tails. It can no longer replace a record or change a count that the shared table
/// updates before the records go to disk or to the merge.
class AdaptiveSharedCombiner
{
public:
    AdaptiveSharedCombiner(size_t producers_, const AggregationSettings & settings);
    ~AdaptiveSharedCombiner();

    /// Each retained record can supply the count of one slot. A table can retire during the write,
    /// so only the generation that requested the positions can take them.
    class PendingCounts
    {
        friend class AdaptiveSharedCombiner;

        PaddedPODArray<UInt32> slots;
        UInt64 generation = 0;
    };

    enum class Result : UInt8
    {
        Skipped,
        WriteOnly,
        PublishCounts,
    };

    /// Filters the fixed-width records left by local combining. On `Skipped` the tails can still
    /// follow their records. Otherwise the caller releases them even if the batch is now empty.
    /// On `PublishCounts` the writer reports the retained records' positions with `publish`.
    [[nodiscard]] Result combine(
        AdaptiveAggregationProducer & producer, size_t key_size, const AdaptiveRowSelection * selection, bool simple_count);

    /// Probes a column of numeric keys when the shared table is active. The caller guarantees
    /// that the local probe is bypassed and the tails are closed. Only runs that need writing
    /// enter the batch. On `Skipped` the caller stages the block as usual.
    template <typename Key>
    [[nodiscard]] Result tryCombineDirect(
        AdaptiveAggregationProducer & producer, std::span<const Key> keys, size_t first_row, bool simple_count)
    {
        static_assert(std::is_same_v<Key, UInt32> || std::is_same_v<Key, UInt64>);
        const DirectInput input{reinterpret_cast<const char *>(keys.data()), keys.size(), first_row};
        return process(producer, sizeof(Key), nullptr, simple_count, input);
    }

    /// Makes the counts of the written records available to other producers.
    void publish(const AdaptiveAggregationProducer & producer, std::span<char * const> positions, size_t count_offset);

    /// Applies outstanding counts and forgets all record positions. The caller does this before
    /// reading or freeing any of the producers' records.
    void reset();

private:
    struct Generation;

    struct DirectInput
    {
        const char * keys;
        size_t rows;
        size_t first_row;
    };

    Result process(
        AdaptiveAggregationProducer & producer,
        size_t width,
        const AdaptiveRowSelection * selection,
        bool simple_count,
        DirectInput direct);

    /// The caller holds the exclusive lock, so all producers have stopped using these tables.
    void discardGeneration();

    const size_t producers;
    const size_t spill_share;
    const bool enabled;
    SharedMutex mutex;
    std::unique_ptr<Generation> state;
    UInt64 generation = 0;
};

}
