#pragma once

#include <base/getL2CacheSize.h>
#include <base/sanitizer_defs.h>
#include <base/unaligned.h>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/PartitionedHashSet.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <atomic>
#include <bit>
#include <cmath>
#include <limits>
#include <memory>
#include <span>


/// The layout of a `RegionHashSet`, which `RegionHashSet::chooseLayout` gives: `num_regions` regions that
/// start with `region_cells` cells each, a power of two. The regions are a whole number for each of the `1 <<
/// bucket_bits` buckets that fill them (see `RegionHashSet::regionOf`), so their number need not be a power
/// of two. A filter of `1 << filter_bits` bits stands in front of the cells, none when `filter_bits` is 0.
struct RegionHashLayout
{
    size_t num_regions = 0;
    size_t region_cells = 0;
    size_t bucket_bits = 0;
    size_t filter_bits = 0;

    /// The cells of all regions while no region has grown.
    [[nodiscard]] size_t numCells() const { return num_regions * region_cells; }
};

/// A set of keys, unsigned integers, in `num_regions` regions, the partitions of a `PartitionedHashSet`, each
/// of which starts with the same number of cells, a power of two. The policy `Hashes` gives two hashes of a
/// key: the top bits of `Hashes::regionHash` name its region (see `regionOf`), and the low bits of
/// `Hashes::cellHash` name its cell in the table of the region, so the keys of a region spread over all its
/// cells. With `Hashes::prehashed`, the first word of a key is a hash, which places it without more hashing.
///
/// The tables keep the keys of a chain of collisions in the order of their home cells (see
/// `PartitionedHashSet`).
///
/// It is filled bucket by bucket, a bucket being the keys whose region hashes start with the same bits (see
/// `fillBucket`). Different buckets may be filled at the same time, because a region has its own cells, and
/// the cells that one thread fills fit its cache. The fill calls back for every key that it inserts, so the
/// caller can keep data of its own about the new keys. The build calls `fillBucket` for every bucket and then
/// `finishFill`. After `finishFill` the table is immutable.
///
/// The number of cells of a region is chosen before the first key, from an estimate of the distinct keys
/// (`chooseLayout`). A region that gets more keys than `max_region_fill_percent` of its cells grows in the
/// thread that fills it, which happens only when the estimate is far too low.
///
/// A cell is a `Cell`. When it is narrower than `Key`, a cell holds (key - smallest key + 1), and the caller
/// guarantees that the largest key minus the smallest is below the largest `Cell`: a set of `UInt64`
/// identifiers that span less than 4 billion values takes 4 bytes per cell. A narrow cell is never 0, so the
/// tables never keep the zero key apart.
///
/// Lookups:
/// - A lookup checks that the key lies between the smallest and the largest key of the set, so that a key
///   outside reads no cell. Narrow cells need the check. Wide cells have it only when the keys span less than
///   half of the values of `Key`: the keys of hash values span them all, so probes of such values are inside
///   and the check only costs instructions.
/// - A table larger than the second-level cache may have a filter in front of its cells, which settles most
///   lookups of absent keys in the cache (see `chooseFilterBits`).
/// - A batch of probes whose sampled neighbours repeat gives each run of equal keys the answer of its first
///   key (see `comesInRuns`).
template <typename Key, typename Cell, typename Hashes>
class RegionHashSet
{
public:
    static_assert(sizeof(Cell) <= sizeof(Key));
    static constexpr bool narrow = !std::is_same_v<Cell, Key>;
    /// The first word of a prehashed key places it, so its cell holds the key.
    static_assert(!Hashes::prehashed || !narrow);

    using key_type = Key;
    using Layout = RegionHashLayout;

    /// Chooses the layout for about `expected_keys` distinct keys, filled by `1 << bucket_bits` buckets:
    /// - A region has a power of two of cells within half of the second-level cache, so that the region that
    ///   a thread fills stays in its cache.
    /// - Every bucket gets the same whole number of regions, the fewest whose cells hold its share of the
    ///   keys at `target_region_fill_percent`, and the share of a region plus four standard deviations within
    ///   `max_region_fill_percent`, so no region grows when the estimate is right.
    /// - The regions are the largest whose cells exceed what the target asks by at most one part in
    ///   `excess_cells_divisor`, or the smallest allowed.
    /// For example, 70M keys of 8 bytes with a cache of 2 MiB give 2,304 regions of 65,536 cells, 46% full:
    /// 2,048 regions of 131,072 cells, a power of two of each, would be 26% full. With `with_filter`, a table
    /// larger than the second-level cache gets a filter in front of its cells (see `chooseFilterBits`): a
    /// caller that keeps a filter of its own in front of the table passes false.
    static Layout chooseLayout(size_t expected_keys, size_t bucket_bits, bool with_filter)
    {
        const size_t num_buckets = 1ULL << bucket_bits;
        const double keys = static_cast<double>(expected_keys);
        const double wanted_cells = keys * 100 / static_cast<double>(target_region_fill_percent);
        Layout layout;
        layout.bucket_bits = bucket_bits;
        for (layout.region_cells = std::bit_floor(getL2CacheSize() / 2 / sizeof(Cell));; layout.region_cells /= 2)
        {
            const double bucket_cells = static_cast<double>(num_buckets * layout.region_cells);
            size_t regions_per_bucket = std::max<size_t>(1, static_cast<size_t>(std::ceil(wanted_cells / bucket_cells)));
            while (!holdsPeak(keys / static_cast<double>(num_buckets * regions_per_bucket), layout.region_cells))
                ++regions_per_bucket;
            layout.num_regions = num_buckets * regions_per_bucket;
            const double excess_cells = static_cast<double>(layout.numCells()) - wanted_cells;
            if (excess_cells * static_cast<double>(excess_cells_divisor) <= wanted_cells || layout.region_cells == min_region_cells)
            {
                layout.filter_bits = chooseFilterBits(layout, with_filter);
                return layout;
            }
        }
    }

    /// A region takes its cells in the thread that fills it (see `fillBucket`). The caller guarantees that
    /// every key of the set lies between `min_key_` and `max_key_`, and that the cells hold them (see
    /// `cellsHold`).
    RegionHashSet(Layout layout_, Key min_key_, Key max_key_)
        : layout(layout_)
        , min_key(min_key_)
        , max_key(max_key_)
        , lookups_check_bounds(narrow || Key(max_key - min_key) < std::numeric_limits<Key>::max() / 2)
        , regions(layout.num_regions)
    {
        if (layout.filter_bits)
        {
            filter_memory.resize_fill((1ULL << layout.filter_bits) / 64, 0);
            filter_words = filter_memory.data();
        }
        chassert(std::has_single_bit(layout.region_cells));
        chassert(min_key <= max_key && cellsHold(min_key, max_key));
    }

    /// Whether cells of `Cell` hold every key from `min_key` to `max_key`: cells as wide as `Key` hold any
    /// key, and narrow cells hold keys less than the largest `Cell` above `min_key`.
    static bool cellsHold(Key min_key, Key max_key)
    {
        if constexpr (narrow)
            return max_key - min_key < Key(std::numeric_limits<Cell>::max());
        else
            return true;
    }

    /// Returns the most bytes that the build of a table with `layout` takes: its cells and its filter.
    static size_t estimateBuildBytes(Layout layout)
    {
        size_t bytes = layout.numCells() * sizeof(Cell);
        if (layout.filter_bits)
            bytes += (1ULL << layout.filter_bits) / 8;
        return bytes;
    }

    /// Returns the region of `key` among `num_regions` regions: the top 32 bits of its region hash, scaled to
    /// the number of regions. When `num_regions` is `m` regions for each of `1 << bucket_bits` buckets, the
    /// keys of bucket `b`, whose region hashes start with `b` (`topHashBits`), fill the regions from `b * m`
    /// to `b * m + m - 1`.
    static size_t regionOf(Key key, size_t num_regions) { return ((Hashes::regionHash(key) >> 32) * num_regions) >> 32; }

    /// Fills the regions of the bucket `bucket` of the layout with the `bucket_keys` keys that
    /// `for_each_chunk(consume)` passes as `consume(const char * keys, size_t num_keys)`, with their repeats.
    /// The keys need not be aligned. Once it has read them, it calls `release`, so that the caller can free
    /// them before the regions are filled. It calls `on_new_key(key)` for every key that it inserts, on the
    /// thread that fills the bucket. The caller guarantees that all the keys belong to the bucket
    /// (`topHashBits(Hashes::regionHash(key), layout.bucket_bits)`), and that every bucket is filled once, by
    /// one thread.
    template <typename ForEachChunk, typename Release, typename OnNewKey>
    void fillBucket(size_t bucket, size_t bucket_keys, ForEachChunk && for_each_chunk, Release && release, OnNewKey && on_new_key)
    {
        const size_t num_regions = layout.num_regions >> layout.bucket_bits;
        const size_t first_region = bucket * num_regions;

        if (num_regions == 1)
        {
            fillRegion(first_region, for_each_chunk, on_new_key);
            release();
            return;
        }

        /// The keys of the bucket are scattered into one array per region of the bucket, so that each region
        /// is filled in the cache. An array takes its share of the keys and an eighth more, because growing
        /// it copies its keys again. It gets exactly that size, not the next power of two, because the arrays
        /// of every thread that fills a bucket exist at the same time.
        DB::VectorWithMemoryTracking<DB::PaddedPODArray<Key>> region_keys(num_regions);
        const size_t expected_region_keys = bucket_keys / num_regions;
        for (auto & keys : region_keys)
            keys.reserve_exact(expected_region_keys + expected_region_keys / 8 + 16);
        scatterToRegions(region_keys, first_region, for_each_chunk);
        release();

        for (size_t i = 0; i < region_keys.size(); ++i)
        {
            fillRegion(
                first_region + i,
                [&](auto && consume)
                { consume(reinterpret_cast<const char *>(region_keys[i].data()), region_keys[i].size()); },
                on_new_key);
            region_keys[i] = {};
        }
    }

    /// Call once, after every bucket is filled. It fixes the sizes that the getters return.
    void finishFill()
    {
#if defined(DEBUG_OR_SANITIZER_BUILD)
        chassert(filled_regions.load(std::memory_order_relaxed) == layout.num_regions);
#endif
        regions.finishFill();
        const size_t cell_bytes = regions.getBufferSizeInBytes();
        total_bytes = cell_bytes + filter_memory.allocated_bytes();
        prefetch = cell_bytes > getL2CacheSize();
    }

    /// Sets `found[i]` to whether the set has `keys[i]`.
    void containsBatch(std::span<const Key> keys, std::span<UInt8> found) const
    {
        chassert(found.size() == keys.size());
        if (filter_words && filterPays(keys))
            lookUpThroughFilter(keys, found);
        else
            lookUp(keys, found);
    }

    [[nodiscard]] size_t size() const { return regions.size(); }
    [[nodiscard]] size_t getBufferSizeInBytes() const { return total_bytes; }

    /// Calls `function(key)` for every key, each once.
    template <typename Function>
    void forEachValue(Function && function) const
    {
        regions.forEachValue([&](Cell cell) { function(toKey(cell)); });
    }

private:
    /// Regions have at least this many cells, so that a small set does not split into many tiny tables.
    static constexpr size_t min_region_cells = 1024;
    /// The cells of a layout exceed what the target fill asks by at most one part in this many, when its
    /// regions can be small enough (see `chooseLayout`).
    static constexpr size_t excess_cells_divisor = 8;
    /// The share of its cells that a region's expected keys fill at most (see `chooseLayout`).
    static constexpr size_t target_region_fill_percent = 50;
    /// A region that holds more keys than this share of its cells grows (see `chooseLayout`).
    static constexpr size_t max_region_fill_percent = 87;
    /// How far ahead a lookup or an insert prefetches, a power of two: the cache misses of that many overlap.
    static constexpr size_t prefetch_distance = 16;
    /// Lookups in a table up to this size check the home cell and the next one with one branch (see
    /// `PartitionedHashSet::hasNonZero`). In a larger table the misses of the second cell's line cost more
    /// than the branch.
    static constexpr size_t two_cell_lookup_max_bytes = 32 << 20;
    /// The neighbouring keys that `comesInRuns` compares.
    static constexpr size_t run_samples = 64;
    /// The filter is tested for blocks of this many keys, and the ones that it passes are looked up in the
    /// cells.
    static constexpr size_t filter_block_rows = 4096;
    /// The filter takes up to this many bits per cell, 8 per key in a table at the target fill.
    static constexpr size_t filter_bits_per_cell = 4;
    /// A filter of fewer bits per cell passes too many probes of absent keys.
    static constexpr size_t min_filter_bits_per_cell = 2;

    /// The hash that names the cell of what a cell holds in the table of its region.
    struct CellHash
    {
        size_t operator()(Cell cell) const { return Hashes::cellHash(cell); }
    };
    using Regions = PartitionedHashSet<Cell, CellHash, max_region_fill_percent>;

    /// Returns the bits of the filter in front of the cells of a table with `layout`, as a power of two, or 0
    /// for no filter. With `with_filter`, a table larger than the second-level cache gets a filter that fits
    /// half of it, when the filter has at least `min_filter_bits_per_cell` bits per cell: a lookup of an
    /// absent key then mostly reads the filter in the cache instead of a cell in memory.
    static size_t chooseFilterBits(Layout layout, bool with_filter)
    {
        if (!with_filter)
            return 0;
        const size_t cells_of_layout = layout.numCells();
        if (cells_of_layout * sizeof(Cell) <= getL2CacheSize())
            return 0;
        const size_t bits = std::min(std::bit_floor(getL2CacheSize() / 2 * 8), std::bit_floor(cells_of_layout * filter_bits_per_cell));
        /// With at least a word per region, the words of the keys of a bucket are its own, so threads fill
        /// different buckets without atomics.
        if (bits < cells_of_layout * min_filter_bits_per_cell || bits < 64 * layout.num_regions)
            return 0;
        return std::countr_zero(bits);
    }

    /// Whether a region of `region_cells` cells holds `share` keys plus four standard deviations within
    /// `max_region_fill_percent` of its cells.
    static bool holdsPeak(double share, size_t region_cells)
    {
        const double peak = share + 4 * std::sqrt(share);
        return peak * 100 / static_cast<double>(max_region_fill_percent) + 1 <= static_cast<double>(region_cells);
    }

    /// Returns whether the filter settles more than half of `run_samples` keys spread over the batch.
    [[nodiscard]] bool filterPays(std::span<const Key> data) const
    {
        const size_t step = std::max<size_t>(1, data.size() / run_samples);
        size_t samples = 0;
        size_t passed = 0;
        for (size_t i = 0; i < data.size(); i += step, ++samples)
            passed += filterPasses(Hashes::regionHash(data[i]));
        return 2 * passed < samples;
    }

    /// Looks up the keys of `data` in blocks of `filter_block_rows`, in two passes: the first tests the
    /// filter for every key and lists the rows that it passes, the second looks up their keys in the cells. A
    /// key that the filter settles costs a hash and a read of the filter in the cache.
    void lookUpThroughFilter(std::span<const Key> data, std::span<UInt8> found) const
    {
        DB::PaddedPODArray<UInt32> candidate_rows(std::min(data.size(), filter_block_rows));
        DB::PaddedPODArray<Key> candidates;
        DB::PaddedPODArray<UInt8> candidate_found;
        candidates.reserve(candidate_rows.size());
        candidate_found.reserve(candidate_rows.size());
        for (size_t begin = 0; begin < data.size(); begin += filter_block_rows)
        {
            const size_t count = std::min(filter_block_rows, data.size() - begin);
            const auto found_block = found.subspan(begin, count);
            std::fill(found_block.begin(), found_block.end(), UInt8(0));
            UInt32 * __restrict rows = candidate_rows.data();
            const Key * __restrict keys = data.data() + begin;
            size_t num_candidates = 0;
            for (size_t i = 0; i < count; ++i)
            {
                rows[num_candidates] = static_cast<UInt32>(i);
                num_candidates += filterPasses(Hashes::regionHash(keys[i]));
            }
            candidates.resize_assume_reserved(num_candidates);
            candidate_found.resize_assume_reserved(num_candidates);
            for (size_t j = 0; j < num_candidates; ++j)
                candidates[j] = keys[rows[j]];
            lookUp({candidates.data(), candidates.size()}, {candidate_found.data(), candidate_found.size()});
            for (size_t j = 0; j < num_candidates; ++j)
                found_block[rows[j]] = candidate_found[j];
        }
    }

    void lookUp(std::span<const Key> data, std::span<UInt8> found) const
    {
        /// Narrow cells need the check of the bounds, so they have no lookup without it.
        if constexpr (!narrow)
        {
            if (!lookups_check_bounds)
            {
                dispatchLookup</*check_bounds=*/false>(data, found);
                return;
            }
        }
        dispatchLookup</*check_bounds=*/true>(data, found);
    }

    /// Whether the filter has the bit of a key whose region hash is `region_hash`.
    [[nodiscard]] bool filterPasses(UInt64 region_hash) const
    {
        const size_t bit = topHashBits(region_hash, layout.filter_bits);
        return (filter_words[bit / 64] >> (bit % 64)) & 1;
    }

    /// Returns what a cell holds for `key` in a set whose smallest key is `smallest_key`. When the cells are
    /// narrow, the caller guarantees that `key` lies between the smallest and the largest key of the set, or
    /// that the cell is not read: `lookUpBatch` places every key before it checks the bounds, and the
    /// difference wraps around for one outside them.
    static Cell NO_SANITIZE_UNSIGNED_OVERFLOW toCell(Key key, Key smallest_key)
    {
        if constexpr (narrow)
            return static_cast<Cell>(key - smallest_key) + 1;
        else
            return key;
    }

    [[nodiscard]] Cell toCell(Key key) const { return toCell(key, min_key); }

    /// The reverse of `toCell`.
    [[nodiscard]] Key toKey(Cell cell) const
    {
        if constexpr (narrow)
            return Key(cell - 1) + min_key;
        else
            return cell;
    }

    /// Returns whether the keys come in runs of equal keys often enough that a run should take the answer of
    /// its first key: at least one in eight of `run_samples` keys spread over the batch equals the key before
    /// it. Probes in the order of their key give such runs. Random probes give none, and their lookups then
    /// skip the comparison with the previous key.
    static bool comesInRuns(std::span<const Key> data)
    {
        const size_t step = std::max<size_t>(1, data.size() / run_samples);
        size_t pairs = 0;
        size_t repeats = 0;
        for (size_t i = 1; i < data.size(); i += step, ++pairs)
            repeats += data[i] == data[i - 1];
        return repeats > 0 && repeats * 8 >= pairs;
    }

    /// Chooses the lookup for the size of the table and for the runs of the batch.
    template <bool check_bounds>
    void dispatchLookup(std::span<const Key> data, std::span<UInt8> found) const
    {
        const bool two_cells = regions.getBufferSizeInBytes() <= two_cell_lookup_max_bytes;
        const bool runs = comesInRuns(data);
        if (two_cells && runs)
            lookUpBatch</*check_two_cells_first=*/true, check_bounds, /*reuse_previous=*/true>(data, found);
        else if (two_cells)
            lookUpBatch</*check_two_cells_first=*/true, check_bounds, /*reuse_previous=*/false>(data, found);
        else if (runs)
            lookUpBatch</*check_two_cells_first=*/false, check_bounds, /*reuse_previous=*/true>(data, found);
        else
            lookUpBatch</*check_two_cells_first=*/false, check_bounds, /*reuse_previous=*/false>(data, found);
    }

    /// Looks up the keys of `data` (see `containsBatch`).
    /// - With `check_two_cells_first`, a lookup checks the home cell and the next one with one branch (see
    ///   `PartitionedHashSet::hasNonZero`).
    /// - With `check_bounds`, a key outside the bounds of the set reads no cell.
    /// - With `reuse_previous`, a key equal to the key before it takes its answer.
    template <bool check_two_cells_first, bool check_bounds, bool reuse_previous>
    void NO_SANITIZE_UNSIGNED_OVERFLOW lookUpBatch(std::span<const Key> data, std::span<UInt8> found) const
    {
        static_assert(check_bounds || !narrow);

        const size_t num_keys = data.size();
        /// Locals, so that the stores of the results cannot make the loop reload them.
        const Key smallest_key = min_key;
        const Key key_span = max_key - min_key;
        const size_t num_regions = layout.num_regions;
        const bool has_zero_key = regions.hasZero();
        UInt8 * __restrict result = found.data();

        /// The region comes from the key, as `fillBucket` placed it, and the cell from what the cell
        /// holds. For a key outside the keys of the set, which a narrow cell cannot hold, it names a cell
        /// that is not read.
        using Place = typename Regions::Place;
        const auto place_of = [&](Key key) ALWAYS_INLINE
        {
            return regions.locate(regionOf(key, num_regions), toCell(key, smallest_key));
        };

        /// While a key is looked up, the place of the key `prefetch_distance` places ahead is computed and
        /// its home cell prefetched, so the cache misses of that many lookups overlap without a pause.
        Place places[prefetch_distance];
        for (size_t i = 0; i < std::min(prefetch_distance, num_keys); ++i)
        {
            places[i] = place_of(data[i]);
            if (prefetch)
                Regions::prefetch(places[i]);
        }

        for (size_t i = 0; i < num_keys; ++i)
        {
            Place & next_place = places[i % prefetch_distance];
            const Place place = next_place;
            if (i + prefetch_distance < num_keys)
            {
                next_place = place_of(data[i + prefetch_distance]);
                if (prefetch)
                    Regions::prefetch(next_place);
            }

            const Key key = data[i];
            if constexpr (reuse_previous)
            {
                if (i && key == data[i - 1])
                {
                    result[i] = result[i - 1];
                    continue;
                }
            }
            if constexpr (check_bounds)
            {
                /// One comparison: a key below the smallest one wraps around to above the span.
                if (Key(key - smallest_key) > key_span)
                {
                    result[i] = 0;
                    continue;
                }
            }
            /// An empty cell holds 0, so the table keeps the key 0 apart. A narrow cell is never 0.
            if constexpr (!narrow)
            {
                if (key == Key(0))
                {
                    result[i] = has_zero_key;
                    continue;
                }
            }
            result[i] = Regions::template hasNonZero<check_two_cells_first>(place, toCell(key, smallest_key));
        }
    }

    /// Appends each key that `for_each_chunk(consume)` passes to the array of its region in `region_keys`,
    /// the arrays of the regions from `first_region` on. The loop keeps the end and the capacity of every
    /// array in local arrays and sets the sizes once at the end, because `push_back` would store the end of
    /// the array for every key and load it back with the capacity, and its opaque call of the growth would
    /// make the loop reload the fields of the table.
    template <typename ForEachChunk>
    void scatterToRegions(
        DB::VectorWithMemoryTracking<DB::PaddedPODArray<Key>> & region_keys, size_t first_region, ForEachChunk && for_each_chunk) const
    {
        const size_t num_regions = region_keys.size();
        DB::PODArray<Key *> ends(num_regions);
        DB::PODArray<Key *> limits(num_regions);
        for (size_t i = 0; i < num_regions; ++i)
        {
            ends[i] = region_keys[i].data();
            limits[i] = region_keys[i].data() + region_keys[i].capacity();
        }
        const size_t num_regions_of_set = layout.num_regions;
        for_each_chunk([&](const char * keys, size_t num_keys)
        {
            /// Copies whose addresses do not escape: a store of a key may alias the captured variables.
            Key ** const chunk_ends = ends.data();
            Key ** const chunk_limits = limits.data();
            const size_t all_regions = num_regions_of_set;
            const size_t first = first_region;
            for (size_t i = 0; i < num_keys; ++i)
            {
                const Key key = unalignedLoad<Key>(keys + i * sizeof(Key));
                const size_t index = regionOf(key, all_regions) - first;
                if (chunk_ends[index] == chunk_limits[index]) [[unlikely]]
                    growRegionKeys(region_keys[index], chunk_ends[index], chunk_limits[index]);
                *chunk_ends[index]++ = key;
            }
        });
        for (size_t i = 0; i < num_regions; ++i)
            region_keys[i].resize_assume_reserved(ends[i] - region_keys[i].data());
    }

    /// Doubles the capacity of the array of a region whose keys reached it, and moves `end` and `limit` with
    /// it. The array holds the keys up to `end`.
    static NO_INLINE void growRegionKeys(DB::PaddedPODArray<Key> & keys, Key *& end, Key *& limit)
    {
        const size_t size = end - keys.data();
        keys.resize_assume_reserved(size);
        keys.reserve_exact(2 * keys.capacity());
        end = keys.data() + size;
        limit = keys.data() + keys.capacity();
    }

    /// Inserts the keys that `for_each_chunk(consume)` passes into the table of `region`, which takes its
    /// cells here, in the thread that fills it, and calls `on_new_key` for every key that it inserts.
    template <typename ForEachChunk, typename OnNewKey>
    void fillRegion(size_t region, ForEachChunk && for_each_chunk, OnNewKey && on_new_key)
    {
        auto & table = regions.getPartition(region);
        table.reserveCells(layout.region_cells);
        /// A local copy: the conversion loop would otherwise reload the field for every key.
        const Key smallest_key = min_key;
        DB::PODArray<Cell> stored;
        for_each_chunk([&](const char * keys, size_t num_keys)
        {
            /// The keys need not be aligned, and the cells hold `toCell` of them.
            stored.resize(num_keys);
            for (size_t i = 0; i < num_keys; ++i)
            {
                const Key key = unalignedLoad<Key>(keys + i * sizeof(Key));
                chassert(regionOf(key, layout.num_regions) == region);
                chassert(min_key <= key && key <= max_key);
                stored[i] = toCell(key, smallest_key);
            }
            table.template insertMany<prefetch_distance>(stored.data(), num_keys, [&](size_t i) ALWAYS_INLINE
            {
                const Key key = unalignedLoad<Key>(keys + i * sizeof(Key));
                if (filter_words)
                    setFilterBit(key);
                on_new_key(key);
            });
        });
#if defined(DEBUG_OR_SANITIZER_BUILD)
        filled_regions.fetch_add(1, std::memory_order_relaxed);
#endif
    }

    void setFilterBit(Key key)
    {
        const size_t bit = topHashBits(Hashes::regionHash(key), layout.filter_bits);
        filter_words[bit / 64] |= 1ULL << (bit % 64);
    }

    const Layout layout;
    /// Every key of the set lies between them.
    const Key min_key;
    const Key max_key;
    /// Whether lookups check that a key lies between them.
    const bool lookups_check_bounds;
    /// The table of each region, filled by one thread. A table holds `toCell` of the keys of its region.
    Regions regions;
    /// The filter in front of the tables: bit `topHashBits(regionHash(key), layout.filter_bits)` is set for
    /// every key of the set, so the words of a bucket's keys are its own. Empty when `layout.filter_bits` is
    /// 0. It is small, so it comes from the allocator of the process, which keeps its pages between queries.
    DB::PODArray<UInt64> filter_memory;
    UInt64 * filter_words = nullptr;
#if defined(DEBUG_OR_SANITIZER_BUILD)
    /// The regions filled so far, which `finishFill` checks: a region left out would silently miss its keys.
    std::atomic<size_t> filled_regions{0};
#endif

    size_t total_bytes = 0;
    /// Lookups prefetch only when the cells exceed the second-level cache.
    bool prefetch = false;
};
