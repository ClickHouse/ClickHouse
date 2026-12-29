#pragma once

#include <Interpreters/AdaptiveSet/Prefilter/HashFilter.h>
#include <Interpreters/AdaptiveSet/Prefilter/TagFilter.h>
#include <Common/PODArray.h>
#include <base/defines.h>

#include <algorithm>
#include <memory>
#include <span>


namespace DB
{

/// The keys of a set in `Table`, a `HashSet` or a `PartitionedHashSet` of fingerprints (see
/// `FingerprintEncoding`), behind the filters of its keys, which settle most probes of absent keys before the
/// table. Each key is in the filter of its kind (see `hasTag`):
/// - a key with a tag, in the filter of tags (`TagFilter`), which probes test before they compute their
///   fingerprints (see `FingerprintEncoding::containsTagged`); only hash policies with tags have one;
/// - any other key, in the filter of hashes (`HashFilter`) by its hash, when the build gives one. A
///   probe with a tag passes this filter, which does not hold such keys, because the filter of tags has
///   tested it before.
///
/// The table alone answers every probe. A batch goes through the filter of hashes only when the filter
/// settles most of a sample of the batch (see `pays`), because when most lookups find their key, the filter
/// only adds its test. The build fills the filters with the table: a small set notes the tags while it
/// inserts the keys, and fills the filter of hashes in a pass over its table; a partitioned set fills the
/// filter of hashes while its threads fill its buckets, and the filter of tags in a stage after them (see
/// `PartitionedHashSetBuild`).
template <typename Table, typename Hashes>
class FilteredKeys
{
public:
    using key_type = typename Table::key_type;

    /// The keys of `table` behind `hash_filter` and `tag_filter`. The filter of tags exists exactly for keys
    /// with tags (`Hashes::has_tags`), and the filter of hashes when the build gives one. The caller
    /// guarantees that each filter holds the keys of `table` of its kind: the filter of hashes by their
    /// hashes, the filter of tags by their tags, whose fill has finished.
    FilteredKeys(
        std::unique_ptr<Table> table_, std::unique_ptr<HashFilter> hash_filter_, std::unique_ptr<TagFilter> tag_filter_)
        : table(std::move(table_))
        , hash_filter(std::move(hash_filter_))
        , tag_filter(std::move(tag_filter_))
    {
        chassert((tag_filter != nullptr) == Hashes::has_tags);
    }

    /// Whether `key`, a fingerprint, has a tag, so that it belongs to the filter of tags rather than to the
    /// filter of hashes.
    static bool hasTag(key_type key)
    {
        if constexpr (Hashes::has_tags)
            return Hashes::hasTag(key);
        else
            return false;
    }

    /// Adds `key`, a key without a tag, to `filter` through `batch`, the batch of the calling thread. The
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

    /// The filter of the tags of the keys.
    [[nodiscard]] const TagFilter & tagFilter() const
        requires(Hashes::has_tags)
    {
        return *tag_filter;
    }

    [[nodiscard]] size_t size() const { return table->size(); }

    /// Returns the bytes of the table, without the filters.
    [[nodiscard]] size_t getBufferSizeInBytes() const { return table->getBufferSizeInBytes(); }

    /// Returns the bytes of the table and of the filters.
    [[nodiscard]] size_t allocatedBytes() const
    {
        return getBufferSizeInBytes() + (hash_filter ? hash_filter->allocatedBytes() : 0)
            + (tag_filter ? tag_filter->allocatedBytes() : 0);
    }

    template <typename Function>
    void forEachValue(Function && function) const
    {
        table->forEachValue(function);
    }

    /// Appends every key of the table to `keys`, each once (see `HashSetTable::appendKeysTo`).
    void appendKeysTo(PaddedPODArray<key_type> & keys) const { table->appendKeysTo(keys); }

private:
    /// The keys that `pays` samples: enough to tell a filter that settles most keys from one that passes
    /// most, and few, because sets of strings call `containsBatch` for every block of rows of a probe.
    static constexpr size_t samples = 16;

    /// `lookUpPassed` tests the filter for blocks of this many keys before it looks up the keys that it
    /// passes.
    static constexpr size_t block_rows = 4096;

    /// Lists in `rows` the keys `key_at(0 .. count - 1)` that may be keys of the table, which have a tag or
    /// which the filter of hashes may hold, and returns their number.
    template <typename KeyAt>
    size_t listPassed(size_t count, KeyAt && key_at, UInt32 * rows) const
    {
        return hash_filter->listPassed(
            count,
            [&](size_t i) ALWAYS_INLINE { return Hashes::hash(key_at(i)); },
            [&](size_t i) ALWAYS_INLINE { return hasTag(key_at(i)); },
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
    std::unique_ptr<TagFilter> tag_filter;
};

/// Whether the form `T` holds a filter of tags that probes test before they compute fingerprints.
template <typename T>
inline constexpr bool has_tag_filter = false;

template <typename Table, typename Hashes>
inline constexpr bool has_tag_filter<FilteredKeys<Table, Hashes>> = Hashes::has_tags;

}
