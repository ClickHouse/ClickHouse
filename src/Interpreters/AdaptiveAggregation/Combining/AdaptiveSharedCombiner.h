#pragma once

#include <memory>
#include <shared_mutex>
#include <span>

#include <base/types.h>
#include <Common/SharedMutex.h>

namespace DB
{

struct AdaptiveAggregationProducer;
struct AdaptiveRowSelection;

/// Filters records with fixed-width keys after local combining. A record can be skipped only when
/// the records retained for the merge already cover every aggregate. The table owns no aggregate
/// state and can be discarded at any batch boundary, including after a spill.
///
/// All producers first sample the same fraction of keys. If enough records would be redundant,
/// they share one table of exact keys, compared arguments and ordering ranks. They return to
/// sampling when too few lookups save a record.
class AdaptiveSharedCombiner
{
public:
    AdaptiveSharedCombiner(size_t producers_, size_t spill_share_);
    ~AdaptiveSharedCombiner();

    /// Returns true when the caller must release tails that refer to the batch's descriptors.
    /// This includes both a fully filtered batch and one written intact because a local miss
    /// replaced a record from an earlier batch.
    [[nodiscard]] bool combine(AdaptiveAggregationProducer & producer, size_t width, const AdaptiveRowSelection * selection);

    /// Probes `UInt32` or `UInt64` keys directly from the column for key-only grouping. The caller
    /// guarantees that the local probe is bypassed and the tails are closed. Only runs that need
    /// writing enter the batch. If the table is inactive, returns false so the caller stages the
    /// block as usual.
    template <typename Key>
    [[nodiscard]] bool tryCombineDirect(AdaptiveAggregationProducer & producer, std::span<const Key> keys, size_t first_row);

private:
    struct Generation;
    struct Reduction;

    void finishBatch(std::shared_lock<SharedMutex> & lock, const Reduction & part);

    const size_t producers;
    const size_t spill_share;
    SharedMutex mutex;
    std::unique_ptr<Generation> state;
};

}
