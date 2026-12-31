#pragma once

#include <Interpreters/AdaptiveSet/Prefilter/HashFilter.h>
#include <Common/PODArray.h>
#include <base/defines.h>

#include <algorithm>
#include <memory>
#include <span>


namespace DB
{

/// A table with an optional filter of its keys' hashes. A batch uses the filter only when it
/// settles most of a sample of the batch, because otherwise the extra lookup costs more than it saves.
template <typename Table, typename Hashes>
class FilteredKeys
{
public:
    using key_type = typename Table::key_type;

    /// If the caller supplies a filter, it must contain the hash of every key in the table.
    FilteredKeys(std::unique_ptr<Table> table_, std::unique_ptr<HashFilter> hash_filter_)
        : table(std::move(table_))
        , hash_filter(std::move(hash_filter_))
    {
    }

    /// Adds `key`, a fingerprint, to `filter` through `batch`, the batch of the calling thread. The
    /// filter takes the hash of the key, whose top bits name its route bucket, so the threads that
    /// fill different buckets add keys at the same time (see `HashFilter`).
    static void addToHashFilter(HashFilter & filter, HashFilter::Batch & batch, key_type key)
    {
        filter.add(batch, Hashes::hash(key));
    }

    void containsBatch(std::span<const key_type> keys, std::span<UInt8> found) const
    {
        if (hash_filter && pays(keys))
            lookUpPassed(keys, found);
        else
            table->containsBatch(keys, found);
    }

    [[nodiscard]] size_t size() const { return table->size(); }

    /// Returns the bytes of the table, without the filters.
    [[nodiscard]] size_t getBufferSizeInBytes() const { return table->getBufferSizeInBytes(); }

    /// Returns the bytes of the table and of the filters.
    [[nodiscard]] size_t allocatedBytes() const
    {
        return getBufferSizeInBytes() + (hash_filter ? hash_filter->allocatedBytes() : 0);
    }

    template <typename Function>
    void forEachValue(Function && function) const
    {
        table->forEachValue(function);
    }

    /// Appends every key of the table to `keys`, each once (see `HashSetTable::appendKeysTo`).
    void appendKeysTo(PaddedPODArray<key_type> & keys) const { table->appendKeysTo(keys); }

private:
    /// A small sample keeps the decision cheap even when every lookup hits.
    static constexpr size_t samples = 16;

    /// `lookUpPassed` tests the filter for blocks of this many keys before it looks up the keys that it
    /// passes.
    static constexpr size_t block_rows = 4096;

    /// Lists in `rows` the keys that pass the filter and returns their number.
    template <typename KeyAt>
    size_t listPassed(size_t count, KeyAt && key_at, UInt32 * rows) const
    {
        return hash_filter->listPassed(
            count,
            [&](size_t i) ALWAYS_INLINE { return Hashes::hash(key_at(i)); },
            rows);
    }

    /// Returns whether the filter of hashes settles more than half of up to `samples` keys spread over
    /// `keys`.
    [[nodiscard]] bool pays(std::span<const key_type> keys) const
    {
        const size_t step = std::max<size_t>(1, keys.size() / samples);
        const size_t sampled = std::min(samples, keys.size());
        UInt32 rows[samples];
        return 2 * listPassed(sampled, [&](size_t i) ALWAYS_INLINE { return keys[i * step]; }, rows) < sampled;
    }

    /// Sets `found[i]` to whether `keys[i]` is a key of the table, in blocks of `block_rows` keys and two
    /// passes: the first tests the filter of hashes for every key and lists the keys that it passes, the
    /// second looks them up in the table. A key that the filter settles costs a hash and a read of the filter
    /// in the cache.
    void lookUpPassed(std::span<const key_type> keys, std::span<UInt8> found) const
    {
        const size_t block_capacity = std::min(keys.size(), block_rows);
        PaddedPODArray<UInt32> candidate_rows(block_capacity);
        PaddedPODArray<key_type> candidates;
        PaddedPODArray<UInt8> candidate_found;
        candidates.reserve(block_capacity);
        candidate_found.reserve(block_capacity);
        UInt32 * rows = candidate_rows.data();
        for (size_t begin = 0; begin < keys.size(); begin += block_rows)
        {
            const size_t count = std::min(block_rows, keys.size() - begin);
            const auto found_block = found.subspan(begin, count);
            std::fill(found_block.begin(), found_block.end(), UInt8(0));
            const key_type * __restrict block = keys.data() + begin;
            const size_t num_candidates = listPassed(count, [&](size_t i) ALWAYS_INLINE { return block[i]; }, rows);
            candidates.resize_assume_reserved(num_candidates);
            candidate_found.resize_assume_reserved(num_candidates);
            for (size_t j = 0; j < num_candidates; ++j)
                candidates[j] = block[rows[j]];
            table->containsBatch({candidates.data(), candidates.size()}, {candidate_found.data(), candidate_found.size()});
            for (size_t j = 0; j < num_candidates; ++j)
                found_block[rows[j]] = candidate_found[j];
        }
    }

    std::unique_ptr<Table> table;
    std::unique_ptr<HashFilter> hash_filter;
};

}
