#pragma once

#include <Columns/ColumnVector.h>
#include <Common/HashTable/HashSet.h>
#include <Interpreters/AdaptiveSet/AdaptiveSet.h>
#include <Interpreters/AdaptiveSet/Builders/FormPlan.h>
#include <Interpreters/AdaptiveSet/Builders/Builds/IFormBuild.h>
#include <Interpreters/AdaptiveSet/Prefilter/FilteredKeys.h>
#include <Interpreters/AdaptiveSet/Prefilter/HashFilter.h>
#include <Interpreters/AdaptiveSet/Prefilter/TagFilter.h>
#include <Common/HashTable/BitmapSet.h>
#include <Common/PODArray.h>
#include <base/getL2CacheSize.h>

#include <algorithm>
#include <bit>
#include <limits>
#include <memory>
#include <optional>
#include <span>
#include <string_view>


namespace DB
{

/// Builds a small set in one stage with one thread, because a table that fits the cache of one thread takes
/// so few keys faster than routing them to buckets for several threads (see `AdaptiveSetBuilder`, phase
/// `Held`). The stage fills the keys from the fingerprints that `for_each_column(consume)` passes as
/// `consume(std::span<const Key>)`, with their repeats:
/// - dense fingerprints take a bitmap, as `planForm` decides for a large set. The exact number of distinct
///   fingerprints decides it. Without `stats`, the table counts them, and its keys fill the bitmap. With
///   `stats` that say dense, the fingerprints set their bits without a table, and the bitmap counts them:
///   for example, 100,000 keys between 0 and 99,999 take 100,000 stores into 12.5 KiB instead of the fill
///   of a table of 2 MiB and a pass over it;
/// - otherwise one `HashSet` of the fingerprints (see `FingerprintEncoding`), which grows to
///   `cells_per_key` cells per key, as far as its cells fit half of the L2 cache and `max_bytes`,
///   the size limit of the set. Keys with tags also get the filter of their tags. When some keys have no
///   tag, a table that could not grow so far gets a filter of their hashes (see `chooseHashFilter`). The
///   filters do not count toward the limit (see `AdaptiveSet::getTotalByteCount`).
/// The build records each key once as it fills the table. The filters and the explicit elements of the set
/// use this list to avoid scanning the empty cells of a sparse table.
/// When no row gave a key, `finish` returns null.
template <typename Key, typename Hashes, typename ForEachColumn>
class SmallSetBuild final : public IFormBuild
{
public:
    /// `stats_` describes the fingerprints when the streams routed them before the fill.
    SmallSetBuild(ForEachColumn for_each_column_, size_t max_bytes_, std::optional<FingerprintStats<Key>> stats_ = {})
        : for_each_column(std::move(for_each_column_))
        , max_bytes(max_bytes_)
        , stats(std::move(stats_))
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

    ColumnPtr takeDistinctFingerprints() override { return std::move(distinct_fingerprints); }

    [[nodiscard]] std::string_view name() const override { return form_name; }

private:
    /// The table of the keys, placed by the hash of whole fingerprints.
    using Table = HashSet<Key, typename Hashes::KeyHash>;

    /// The table gets this many cells per key once it is filled, as far as its cells fit half of the L2
    /// cache. At most an eighth full, the table settles most absent keys at their home cell, with a
    /// predictable branch. Measurements showed that absent keys cost several times more in a half-full
    /// table, and that a table beyond the cache of a core probes slower under many threads.
    static constexpr size_t cells_per_key = 8;

    /// Grows `table` to `cells_per_key` cells per key, rounded up to a power of two, as far as its cells fit
    /// half of the L2 cache and `max_bytes`.
    static void growTable(Table & table, size_t max_bytes)
    {
        const size_t cells = table.getBufferSizeInCells();
        const size_t cell_bytes = sizeof(typename Table::cell_type);
        const size_t wanted = std::min({
            std::bit_ceil(cells_per_key * table.size()),
            std::bit_floor(getL2CacheSize() / 2 / cell_bytes),
            std::bit_floor(max_bytes / cell_bytes)});
        if (wanted > cells)
            table.reserveCells(wanted);
    }

    /// Returns the form of the filter of hashes in front of `table` (see `HashFilter::choose`). A table of
    /// `cells_per_key` cells per key needs none, because absent keys mostly find their home cell empty. A
    /// table that could not grow so far gets one.
    static HashFilter::Plan chooseHashFilter(const Table & table)
    {
        const size_t cells = table.getBufferSizeInCells();
        if (cells >= cells_per_key * table.size())
            return {};
        return HashFilter::choose(table.size(), cells, /*bucket_bits=*/0);
    }

    /// Fills the hash filter with the keys that have no tag.
    static std::unique_ptr<HashFilter> fillHashFilter(std::span<const Key> distinct_keys, HashFilter::Plan plan)
    {
        using Keys = FilteredKeys<Table, Hashes>;
        auto hash_filter = std::make_unique<HashFilter>(plan);
        HashFilter::Batch batch;
        for (const Key key : distinct_keys)
        {
            if (!Keys::hasTag(key))
                Keys::addToHashFilter(*hash_filter, batch, key);
        }
        hash_filter->flush(batch);
        return hash_filter;
    }

    void fill()
    {
        if constexpr (tracks_bounds<Key, Hashes>)
        {
            if (stats && bitmapPaysFor(stats->min, stats->max, stats->estimated_distinct))
            {
                fillBitmapFirst(*stats);
                return;
            }
        }
        fillTableFirst();
    }

    /// Sets the bits of the fingerprints, which `dense_stats` calls dense, in a bitmap of their bounds. The
    /// bitmap counts them exactly: when the estimate was too high and they are not dense after all, the bitmap
    /// gives its keys, each once, to a table.
    void fillBitmapFirst(const FingerprintStats<Key> & dense_stats)
    {
        auto bitmap = BitmapSet<Key>::createFromKeys(dense_stats.min, dense_stats.max, [&](auto && add)
        {
            for_each_column([&](std::span<const Key> fingerprints)
            {
                for (const Key fingerprint : fingerprints)
                    add(fingerprint);
            });
        });
        if (bitmapPaysFor(dense_stats.min, dense_stats.max, bitmap->size()))
        {
            keys = std::move(bitmap);
            form_name = "a small set in a bitmap";
            return;
        }

        auto distinct = ColumnVector<Key>::create();
        bitmap->appendKeysTo(distinct->getData());
        auto table = std::make_unique<Table>();
        table->reserve(distinct->size());
        for (const Key key : distinct->getData())
            table->insert(key);
        finishTable(std::move(table), std::move(distinct));
    }

    /// Inserts the fingerprints into a table, which counts them exactly. With bounds, dense fingerprints then
    /// go to a bitmap.
    void fillTableFirst()
    {
        auto table = std::make_unique<Table>();

        /// The table takes its cells once, so it does not copy its keys every time it grows.
        if (stats)
            table->reserve(stats->estimated_distinct);

        /// With bounds, the range starts empty and the columns widen it.
        [[maybe_unused]] Key min_fingerprint = std::numeric_limits<Key>::max();
        [[maybe_unused]] Key max_fingerprint{};

        auto distinct = ColumnVector<Key>::create();
        auto & distinct_keys = distinct->getData();
        for_each_column([&](std::span<const Key> fingerprints)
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
            typename Table::LookupResult it;
            bool inserted = false;
            for (const Key fingerprint : fingerprints)
            {
                table->emplace(fingerprint, it, inserted);
                if (inserted)
                    distinct_keys.push_back(fingerprint);
            }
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

        finishTable(std::move(table), std::move(distinct));
    }

    /// Gives `table` its final size and filters. The caller supplies each key of the table once in `distinct`.
    void finishTable(std::unique_ptr<Table> table, typename ColumnVector<Key>::MutablePtr distinct)
    {
        growTable(*table, max_bytes);
        const std::span<const Key> distinct_keys{distinct->getData().data(), distinct->getData().size()};

        std::unique_ptr<TagFilter> tag_filter;
        if constexpr (Hashes::has_tags)
        {
            PODArray<UInt32> tags;
            for (const Key key : distinct_keys)
            {
                if (FilteredKeys<Table, Hashes>::hasTag(key))
                    tags.push_back(Hashes::tag(key));
            }
            tag_filter = TagFilter::createFilled(table->getBufferSizeInCells(), {tags.data(), tags.size()});
        }

        std::unique_ptr<HashFilter> hash_filter;
        if constexpr (Hashes::has_untagged_keys)
        {
            if (const HashFilter::Plan filter_plan = chooseHashFilter(*table))
            {
                hash_filter = fillHashFilter(distinct_keys, filter_plan);
                form_name = "a small set behind a filter";
            }
        }
        keys = std::make_unique<SmallSetKeys<Key, Hashes>>(std::move(table), std::move(hash_filter), std::move(tag_filter));
        distinct_fingerprints = std::move(distinct);
    }

    ForEachColumn for_each_column;
    const size_t max_bytes;
    const std::optional<FingerprintStats<Key>> stats;
    bool filled = false;

    /// The keys once the stage has filled them, and the name of their form. No keys when no row gave one.
    std::optional<KeysInMemory> keys;
    std::string_view form_name = "a small set";

    /// A bitmap needs no separate list because it enumerates its keys in one pass over its bits.
    ColumnPtr distinct_fingerprints;
};

}
