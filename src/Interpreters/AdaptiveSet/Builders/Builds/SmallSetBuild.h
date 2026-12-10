#pragma once

#include <Common/HashTable/HashSet.h>
#include <Interpreters/AdaptiveSet/AdaptiveSet.h>
#include <Interpreters/AdaptiveSet/Builders/FormPlan.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/IFormBuild.h>
#include <Interpreters/AdaptiveSet/Prefilter/FilteredKeys.h>
#include <Interpreters/AdaptiveSet/Prefilter/TagFilter.h>
#include <Common/HashTable/BitmapSet.h>
#include <Common/PODArray.h>
#include <base/getL2CacheSize.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <memory>
#include <optional>
#include <string_view>


namespace DB
{

/// The table of a small set gets this many cells per key once it is filled, as far as its cells fit half of
/// the L2 cache. At most an eighth full, the table settles most absent keys at their home cell, with a
/// predictable branch. Measurements showed that absent keys cost several times more in a half-full table,
/// and that a table beyond the cache of a core probes slower under many threads.
inline constexpr size_t small_set_cells_per_key = 8;

/// Grows `table`, a `HashSet`, to `small_set_cells_per_key` cells per key, rounded up to a power of two, as
/// far as its cells fit half of the L2 cache and `max_bytes`.
template <typename Table>
void growSmallSet(Table & table, size_t max_bytes)
{
    const size_t cells = table.getBufferSizeInCells();
    const size_t cell_bytes = table.getBufferSizeInBytes() / cells;
    const size_t wanted = std::min({
        std::bit_ceil(small_set_cells_per_key * std::max<size_t>(1, table.size())),
        std::bit_floor(getL2CacheSize() / 2 / cell_bytes),
        std::bit_floor(max_bytes / cell_bytes)});
    if (wanted > cells)
        table.reserveCells(wanted);
}

/// Returns the bits of the filter of hashes in front of `table`, a `HashSet`, or 0 for none (see
/// `HashBitFilter`). A table of `small_set_cells_per_key` cells per key needs none, because absent keys
/// mostly find their home cell empty. A table that could not grow so far gets one.
template <typename Table>
size_t chooseSmallSetFilterBits(const Table & table)
{
    const size_t cells = table.getBufferSizeInCells();
    if (cells >= small_set_cells_per_key * table.size())
        return 0;
    return HashBitFilter::chooseBits(cells, /*min_bits=*/0);
}

/// Returns the filter of the tags of the keys of `table`, a `HashSet`, filled on this thread: the keys are
/// one bucket of the filter (see `TagFilter`).
template <typename Hashes, typename Table>
std::unique_ptr<TagFilter> fillTagFilter(const Table & table)
{
    auto tag_filter = std::make_unique<TagFilter>(table.getBufferSizeInCells());
    TagFilter::BucketTags tags;
    table.forEachValue([&](typename Table::key_type fingerprint)
    {
        if (FilteredKeys<Table, Hashes>::hasTag(fingerprint))
            tag_filter->note(tags, Hashes::tag(fingerprint));
    });
    tag_filter->keep(std::move(tags));
    for (size_t segment = 0; segment < tag_filter->numSegments(); ++segment)
        tag_filter->fillSegment(segment);
    tag_filter->finishFill();
    return tag_filter;
}

/// Returns the filter of hashes of `filter_bits` bits of the keys of `table`, a `HashSet`, that have no tag,
/// filled on this thread.
template <typename Hashes, typename Table>
std::unique_ptr<HashBitFilter> fillHashFilter(const Table & table, size_t filter_bits)
{
    using Keys = FilteredKeys<Table, Hashes>;
    auto hash_filter = std::make_unique<HashBitFilter>(filter_bits);
    table.forEachValue([&](typename Table::key_type fingerprint)
    {
        if (!Keys::hasTag(fingerprint))
            Keys::addToHashFilter(*hash_filter, fingerprint);
    });
    return hash_filter;
}

/// Builds a small set in one stage with one thread, because a table that fits the cache of one thread takes
/// so few keys faster than routing them to buckets for several threads (see `AdaptiveSetBuilder`, phase
/// `Held`). The stage fills the keys from the fingerprints that `for_each_column(consume)` passes as
/// `consume(const PaddedPODArray<Key> &)`, with their repeats:
/// - dense fingerprints take a bitmap, as `planForm` decides for a large set;
/// - otherwise one `HashSet`, which grows to `small_set_cells_per_key` cells per key, as far as its cells fit
///   half of the L2 cache and `max_bytes`, the size limit of the set. Keys with tags also get the filter of
///   their tags. When some keys have no tag, a table that could not grow so far gets a filter of their
///   hashes, filled with the table (see `chooseSmallSetFilterBits`). The filters do not count toward the
///   limit (see `AdaptiveSet::getTotalByteCount`).
/// When no row gave a key, `finish` returns null.
template <typename Key, typename Hashes, typename ForEachColumn>
class SmallSetBuild final : public IFormBuild
{
public:
    SmallSetBuild(ForEachColumn for_each_column_, size_t max_bytes_)
        : for_each_column(std::move(for_each_column_))
        , max_bytes(max_bytes_)
    {
    }

    [[nodiscard]] size_t numStages() const override { return 1; }
    [[nodiscard]] size_t numWorkers(size_t /*stage*/) const override { return 1; }

    /// The stage has one part, which fills the whole set.
    bool buildNext(size_t /*stage*/) override
    {
        if (filled)
            return false;
        filled = true;
        fill();
        return true;
    }

    std::optional<AdaptiveSetKeys> finish() override
    {
        if (!keys)
            return std::nullopt;
        return std::move(*keys);
    }

    [[nodiscard]] std::string_view name() const override { return form_name; }

private:
    /// The table of the keys, placed by the hash of whole fingerprints.
    using Table = HashSet<Key, typename Hashes::KeyHash>;

    void fill()
    {
        auto table = std::make_unique<Table>();

        /// With bounds, the range starts empty and the columns widen it.
        [[maybe_unused]] Key min_fingerprint = std::numeric_limits<Key>::max();
        [[maybe_unused]] Key max_fingerprint{};
        for_each_column([&](const PaddedPODArray<Key> & fingerprints)
        {
            if constexpr (tracks_bounds<Key, Hashes>)
            {
                if (!fingerprints.empty())
                {
                    const auto [column_min, column_max] = std::ranges::minmax(fingerprints);
                    min_fingerprint = std::min(min_fingerprint, column_min);
                    max_fingerprint = std::max(max_fingerprint, column_max);
                }
            }
            for (const Key fingerprint : fingerprints)
                table->insert(fingerprint);
        });
        if (!table->size())
            return;

        if constexpr (tracks_bounds<Key, Hashes>)
        {
            /// The table counts the distinct fingerprints exactly.
            if (bitmapPaysFor(min_fingerprint, max_fingerprint, table->size()))
            {
                keys = BitmapSet<Key>::createFrom(*table, min_fingerprint, max_fingerprint);
                form_name = "a small set in a bitmap";
                return;
            }
        }

        growSmallSet(*table, max_bytes);

        std::unique_ptr<TagFilter> tag_filter;
        if constexpr (Hashes::has_tags)
            tag_filter = fillTagFilter<Hashes>(*table);

        std::unique_ptr<HashBitFilter> hash_filter;
        if constexpr (Hashes::has_untagged_keys)
        {
            if (const size_t filter_bits = chooseSmallSetFilterBits(*table))
            {
                hash_filter = fillHashFilter<Hashes>(*table, filter_bits);
                form_name = "a small set behind a filter";
            }
        }
        keys = std::make_unique<SmallSetKeys<Key, Hashes>>(std::move(table), std::move(hash_filter), std::move(tag_filter));
    }

    ForEachColumn for_each_column;
    const size_t max_bytes;
    bool filled = false;

    /// The keys once the stage has filled them, and the name of their form. No keys when no row gave one.
    std::optional<KeysInMemory> keys;
    std::string_view form_name = "a small set";
};

}
