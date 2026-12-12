#pragma once

#include <base/arithmeticOverflow.h>
#include <base/getL2CacheSize.h>
#include <base/sanitizer_defs.h>
#include <base/sort.h>
#include <base/unaligned.h>
#include <Common/Allocator.h>
#include <Common/CacheLine.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/HashTable/Prefetching.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <atomic>
#include <cstring>
#include <iterator>
#include <limits>
#include <span>
#include <type_traits>
#include <utility>

/// The layout of a `PartitionedHashSet`, which `PartitionedHashSet::chooseLayout` gives: `num_regions`
/// regions of `region_cells` cells each, one after another in one array. The regions are a whole number for
/// each of the `1 << bucket_bits` buckets that fill them (see `PartitionedHashSet::regionOf`).
struct PartitionedHashSetLayout
{
    size_t num_regions = 0;
    size_t region_cells = 0;
    size_t bucket_bits = 0;

    [[nodiscard]] size_t numCells() const { return num_regions * region_cells; }
};

/// A set of keys, unsigned integers, in one array of cells with open addressing. The policy `Hashes` gives
/// `Hashes::hash`, one 64-bit hash of a key, and the home cell of a key is the top bits of that hash,
/// scaled to the number of cells (see `homeOf`). So the cells follow the order of the hashes:
/// - A chain of collisions holds its keys in the order of their hashes and never wraps, so the lookup of an
///   absent key ends at the first key with a larger hash, before the empty cell behind the chain. For
///   example, when the cells 5 to 8 hold keys with the home cells 5, 5, 6 and 8, the lookup of an absent key
///   with the home cell 6 ends in cell 8 at the latest.
/// - The keys whose hashes start with the same bits have their home cells in one range of the cells. A region
///   is such a range, small enough for the cache of the thread that fills it, and a bucket, the keys whose
///   hashes start with the same `bucket_bits` bits, owns a whole number of regions next to each other.
/// The regions serve the fill alone: a lookup computes one hash and reads the array at the home cell.
///
/// It is filled bucket by bucket (see `fillBucket`), and different threads may fill different buckets at the
/// same time, because a thread writes only the cells of its bucket. The fill calls back for every key that
/// it inserts, so the caller can keep data of its own about the new keys. A chain that reaches the last cell
/// of a bucket cannot go on into the cells of the next bucket, which another thread may fill at that time.
/// The keys that pass the end are set aside, and `finishFill`, which one thread calls after every bucket is
/// filled, puts them into the first cells of the next bucket and moves the keys there on by as many cells.
/// These are few keys per bucket, because a chain is short. After `finishFill` the table is immutable.
///
/// The number of cells is chosen before the first key, from an estimate of the distinct keys
/// (`chooseLayout`), and the array keeps its size while the buckets are filled. An estimate that is a little
/// low only makes the table a little fuller. An estimate that is far too low is settled at the end:
/// - A bucket whose keys fill `max_bucket_fill_percent` of its cells takes no more keys into them and sets
///   the others aside, so that no key walks or moves a chain as long as the cells of the bucket.
/// - When a bucket did so, or when the keys fill more than `max_fill_percent` of all the cells, `finishFill`
///   moves the keys into a new array of the right size in one pass over the cells and the keys set aside:
///   both come in the order of their hashes, which is the order of their new cells.
///
/// A cell is a `Cell`. When it is narrower than `Key`, a cell holds (key - smallest key + 1), and the caller
/// guarantees that the largest key minus the smallest is below the largest `Cell`: a set of `UInt64`
/// identifiers that span less than 4 billion values takes 4 bytes per cell. A narrow cell is never 0. Cells
/// as wide as `Key` hold the keys, and the set keeps the zero key apart, because an empty cell holds 0.
///
/// Lookups:
/// - A lookup checks that the key lies between the smallest and the largest key of the set, so that a key
///   outside reads no cell. Narrow cells need the check. Wide cells have it only when the keys span less than
///   half of the values of `Key`: the keys of hash values span them all, so probes of such values are inside
///   and the check only costs instructions.
/// - A batch of probes whose sampled neighbours repeat gives each run of equal keys the answer of its first
///   key (see `comesInRuns`).
template <typename Key, typename Cell, typename Hashes>
class PartitionedHashSet
{
public:
    static_assert(sizeof(Cell) <= sizeof(Key));
    static constexpr bool narrow = !std::is_same_v<Cell, Key>;

    using key_type = Key;
    using Layout = PartitionedHashSetLayout;

    /// Chooses the layout for about `expected_keys` distinct keys, filled by `1 << bucket_bits` buckets:
    /// - The cells are those that the keys fill to `target_fill_percent`, at least `min_bucket_cells` per
    ///   bucket. Every bucket gets the same number of them.
    /// - The cells of a bucket are split into the fewest equal regions within half of the second-level cache,
    ///   so that the region that a thread fills stays in its cache.
    /// For example, 70M keys of 8 bytes in 256 buckets with a cache of 2 MiB give 1,280 regions of 109,375
    /// cells, 50% full.
    static Layout chooseLayout(size_t expected_keys, size_t bucket_bits)
    {
        const size_t num_buckets = 1ULL << bucket_bits;
        const size_t wanted_cells = expected_keys * 100 / target_fill_percent;
        const size_t bucket_cells = std::max(min_bucket_cells, (wanted_cells + num_buckets - 1) / num_buckets);
        const size_t max_region_cells = getL2CacheSize() / 2 / sizeof(Cell);
        const size_t regions_per_bucket = (bucket_cells + max_region_cells - 1) / max_region_cells;

        Layout layout;
        layout.bucket_bits = bucket_bits;
        layout.num_regions = num_buckets * regions_per_bucket;
        layout.region_cells = (bucket_cells + regions_per_bucket - 1) / regions_per_bucket;
        return layout;
    }

    /// Allocates the cells. The threads that fill the buckets are the first to write them (see `fillBucket`).
    /// The caller guarantees that every key of the set lies between `min_key_` and `max_key_`, and that the
    /// cells hold them (see `cellsHold`).
    PartitionedHashSet(Layout layout_, Key min_key_, Key max_key_)
        : layout(layout_)
        , min_key(min_key_)
        , max_key(max_key_)
        , lookups_check_bounds(narrow || Key(max_key - min_key) < std::numeric_limits<Key>::max() / 2)
        , num_cells(layout.numCells())
        , cells(num_cells + spare_cells)
        , filled_buckets(1ULL << layout.bucket_bits)
    {
        chassert(min_key <= max_key && cellsHold(min_key, max_key));

        /// No bucket clears the spare cells, so the constructor does.
        memset(static_cast<void *>(cells.data() + num_cells), 0, spare_cells * sizeof(Cell));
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

    /// Returns the most bytes that the build of a table with `layout` takes: its cells.
    static size_t estimateBuildBytes(Layout layout) { return (layout.numCells() + spare_cells) * sizeof(Cell); }

    /// Fills the regions of the bucket `bucket` of the layout with the `bucket_keys` keys that
    /// `for_each_chunk(consume)` passes as `consume(const char * keys, size_t num_keys)`, with their repeats.
    /// The keys need not be aligned. Once it has read them, it calls `release`, so that the caller can free
    /// them before the regions are filled. The table calls `on_new_key(key)` once for every key that it
    /// inserts, on the thread that fills the bucket. The caller guarantees that all the keys belong to the
    /// bucket (`topHashBits(Hashes::hash(key), layout.bucket_bits)`), and that every bucket is filled
    /// once, by one thread.
    template <typename ForEachChunk, typename Release, typename OnNewKey>
    void fillBucket(size_t bucket, size_t bucket_keys, ForEachChunk && for_each_chunk, Release && release, OnNewKey && on_new_key)
    {
        const size_t num_regions = layout.num_regions >> layout.bucket_bits;
        const size_t first_region = bucket * num_regions;
        BucketFill fill;
        fill.cleared_end = first_region * layout.region_cells;
        fill.end = (first_region + num_regions) * layout.region_cells;
        fill.max_stored_keys = (fill.end - fill.cleared_end) * max_bucket_fill_percent / 100;

        if (num_regions == 1)
        {
            fillRegion(fill, first_region, for_each_chunk, on_new_key);
            release();
        }
        else
        {
            /// The keys of the bucket are scattered into one array per region of the bucket, so that each
            /// region is filled in the cache. An array takes its share of the keys and an eighth more,
            /// because growing it copies its keys again. It gets exactly that size, not the next power of
            /// two, because the arrays of every thread that fills a bucket exist at the same time.
            DB::VectorWithMemoryTracking<DB::PaddedPODArray<Key>> region_keys(num_regions);
            const size_t expected_region_keys = bucket_keys / num_regions;
            for (auto & keys : region_keys)
                keys.reserve_exact(expected_region_keys + expected_region_keys / 8 + 16);
            scatterToRegions(region_keys, first_region, for_each_chunk);
            release();

            for (size_t i = 0; i < region_keys.size(); ++i)
            {
                fillRegion(
                    fill,
                    first_region + i,
                    [&](auto && consume)
                    { consume(reinterpret_cast<const char *>(region_keys[i].data()), region_keys[i].size()); },
                    on_new_key);
                region_keys[i] = {};
            }
        }
        finishBucket(fill, bucket, on_new_key);
    }

    /// Call once, on one thread, after every bucket is filled. It gives the keys that the buckets set aside
    /// their cells, and fixes the sizes that the getters return.
    void finishFill()
    {
#if defined(DEBUG_OR_SANITIZER_BUILD)
        chassert(num_filled_buckets.load(std::memory_order_relaxed) == filled_buckets.size());
#endif
        size_t num_keys = 0;
        bool out_of_cells = false;
        for (const FilledBucket & filled : filled_buckets)
        {
            num_keys += filled.stored_keys + filled.passed_keys.size();
            out_of_cells |= filled.out_of_cells;
        }

        if (out_of_cells || num_keys * 100 > num_cells * max_fill_percent)
            moveToNewArray(num_keys);
        else
            placePassedKeys();
        decltype(filled_buckets){}.swap(filled_buckets);

        total_size = num_keys + has_zero_key;
        total_bytes = cells.size() * sizeof(Cell);
    }

    /// Sets `found[i]` to whether the set has `data[i]`.
    void containsBatch(std::span<const Key> data, std::span<UInt8> found) const
    {
        chassert(found.size() == data.size());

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

    [[nodiscard]] size_t size() const { return total_size; }
    [[nodiscard]] size_t getBufferSizeInBytes() const { return total_bytes; }

    /// Calls `function(key)` for every key, each once.
    template <typename Function>
    void forEachValue(Function && function) const
    {
        if (has_zero_key)
            function(Key{});
        for (const Cell & cell : cells)
            if (cell != Cell{})
                function(toKey(cell, min_key));
    }

    /// Appends every key to `keys`, each once. The cells are compacted without a branch per cell: every cell
    /// is stored at the end of `keys`, and the end moves on only past a key. A branch on the empty cells is
    /// mispredicted for a large share of the cells of a table that is about half full. Call it after
    /// `finishFill`.
    void appendKeysTo(DB::PaddedPODArray<Key> & keys) const
    {
        const size_t old_size = keys.size();

        /// One element more than the keys, for the store of an empty cell after the last key.
        keys.resize(old_size + total_size + 1);
        Key * end = keys.data() + old_size;
        if (has_zero_key)
            *end++ = Key{};
        const Key smallest_key = min_key;
        for (const Cell & cell : cells)
        {
            *end = toKey(cell, smallest_key);
            end += cell != Cell{};
        }
        keys.resize_assume_reserved(end - keys.data());
    }

private:
    /// A bucket has at least this many cells, so that the table of a set with few distinct keys stays sparse.
    static constexpr size_t min_bucket_cells = 1024;

    /// The share of the cells that the expected keys fill (see `chooseLayout`).
    static constexpr size_t target_fill_percent = 50;

    /// A table whose keys fill more than this share of its cells moves them into a new array (see
    /// `finishFill`), because lookups in a fuller table walk long chains.
    static constexpr size_t max_fill_percent = 75;

    /// A bucket takes keys into its cells up to this share of them (see `fillRegion`). It is above
    /// `max_fill_percent`, so that a bucket with a few keys more than its share stays as it is.
    static constexpr size_t max_bucket_fill_percent = 87;

    /// The array has this many cells behind the home cells, which take the chain that passes the last home
    /// cell. The last of them stays empty, so a lookup always ends. They are far more than the cells of a
    /// chain in a table within `max_fill_percent`; a longer chain gets more of them (see `placePassedKeys`).
    static constexpr size_t spare_cells = 1024;

    /// A chain that reaches the last cleared cell of a bucket clears this many more (see `fillRegion`).
    static constexpr size_t chain_clear_cells = 512;

    /// The keys that found no cell in a bucket drop their repeats once they are at least this many (see
    /// `noteUnplacedKey`).
    static constexpr size_t min_unplaced_keys_to_compact = 4096;

    /// How far ahead a lookup or an insert prefetches, a power of two: the cache misses of that many overlap.
    static constexpr size_t prefetch_distance = 16;

    /// Lookups in a table up to this size check the home cell and the next one with one branch (see
    /// `hasNonZero`). In a larger table the misses of the second cell's line cost more than the branch.
    static constexpr size_t two_cell_lookup_max_bytes = 32 << 20;

    /// The neighbouring keys that `comesInRuns` compares.
    static constexpr size_t run_samples = 64;

    /// What the thread that fills a bucket keeps about it.
    struct BucketFill
    {
        /// The cells of the bucket end before `end`, and those before `cleared_end` are cleared.
        size_t cleared_end = 0;
        size_t end = 0;

        /// The keys in the cells, and the most that the cells take.
        size_t stored_keys = 0;
        size_t max_stored_keys = 0;

        /// Whether the bucket has the zero key, which cells as wide as `Key` cannot hold.
        bool has_zero_key = false;

        /// The keys set aside: those that a later key moved out of the last cell of the bucket, each once,
        /// and those that found no cell, with their repeats. A key can be in both.
        DB::PODArray<Key> moved_out_keys;
        DB::PODArray<Key> unplaced_keys;

        /// The size of `unplaced_keys` at which they drop their repeats next.
        size_t unplaced_keys_to_compact = min_unplaced_keys_to_compact;

        /// Whether a key found no cell because the cells hold `max_stored_keys` keys.
        bool out_of_cells = false;
    };

    /// What a filled bucket leaves for `finishFill`: the number of its keys in the cells, and the keys set
    /// aside, each once, in the order of their hashes. They passed the end of the bucket, so their hashes are
    /// at least as large as those of the keys in its cells, unless the bucket ran `out_of_cells`.
    struct FilledBucket
    {
        size_t stored_keys = 0;
        DB::PODArray<Key> passed_keys;
        bool out_of_cells = false;
    };

    /// Returns what a cell holds for `key` in a set whose smallest key is `smallest_key`. When the cells are
    /// narrow, the caller guarantees that `key` lies between the smallest and the largest key of the set.
    static Cell ALWAYS_INLINE toCell(Key key, Key smallest_key)
    {
        if constexpr (narrow)
            return static_cast<Cell>(key - smallest_key) + 1;
        else
            return key;
    }

    /// The reverse of `toCell`.
    static Key ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW toKey(Cell cell, Key smallest_key)
    {
        if constexpr (narrow)
            return Key(cell - 1) + smallest_key;
        else
            return cell;
    }

    /// Returns the home cell among `num_cells` cells of a key whose `Hashes::hash` is `hash`: the hash
    /// as a fraction of all hashes, times the number of cells. It grows with the hash. When `num_cells` is
    /// `m` cells for each of `1 << bucket_bits` buckets, the keys of bucket `b`, whose hashes start with `b`
    /// (`topHashBits`), have their home cells from `b * m` to `b * m + m - 1`.
    static size_t ALWAYS_INLINE homeOf(UInt64 hash, size_t num_cells)
    {
        return static_cast<size_t>((static_cast<unsigned __int128>(hash) * num_cells) >> 64);
    }

    /// Returns the region of `key` among `num_regions` regions, as `homeOf` returns its home cell.
    static size_t ALWAYS_INLINE regionOf(Key key, size_t num_regions) { return homeOf(Hashes::hash(key), num_regions); }

    /// The hash of the key that `cell` holds.
    static UInt64 ALWAYS_INLINE hashOfCell(Cell cell, Key smallest_key) { return Hashes::hash(toKey(cell, smallest_key)); }

    /// Whether `left` comes before `right`: by their hashes, which the cells follow, and among equal hashes
    /// by the keys. The cells keep keys with equal hashes in no particular order. The keys break the ties,
    /// so that sorting the keys set aside puts the repeats of a key next to each other.
    static bool comesBefore(Key left, Key right)
    {
        const UInt64 left_hash = Hashes::hash(left);
        const UInt64 right_hash = Hashes::hash(right);
        return left_hash != right_hash ? left_hash < right_hash : left < right;
    }

    /// Sorts `keys` by `comesBefore` and drops their repeats.
    static void sortAndDropRepeats(DB::PODArray<Key> & keys)
    {
        ::sort(keys.begin(), keys.end(), comesBefore);
        keys.resize_assume_reserved(std::unique(keys.begin(), keys.end()) - keys.begin());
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
        const bool two_cells = total_bytes <= two_cell_lookup_max_bytes;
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

    /// Prefetches the home cell `home`. A lookup often reads the cell after the home cell too, which is on
    /// the next cache line for the last home cell of every line. With four cells or fewer per line, that is
    /// often enough to always prefetch the line of the next cell too, which is the line of the home cell for
    /// the other lookups: a branch on it would be taken for lookups in no order, and mispredicted.
    static void ALWAYS_INLINE prefetchHome(const Cell * table, size_t home)
    {
        DB::prefetchAddress(table + home);
        if constexpr (DB::CH_CACHE_LINE_SIZE / sizeof(Cell) <= 4)
            DB::prefetchAddress(table + home + 1);
    }

    /// Returns whether the chain from `position` holds `value`, `toCell` of `key`. The caller guarantees that
    /// the cell at `position` neither holds the key nor is empty. The chain ends at an empty cell at the
    /// latest, because the last cell of the array is empty.
    static bool ALWAYS_INLINE walkChain(const Cell * table, size_t position, Key key, Cell value, Key smallest_key)
    {
        const UInt64 hash = Hashes::hash(key);
        while (true)
        {
            /// The keys behind one with a larger hash have larger hashes too.
            if (hashOfCell(table[position], smallest_key) > hash)
                return false;
            ++position;
            const Cell resident = table[position];
            if (resident == Cell{})
                return false;
            if (resident == value)
                return true;
        }
    }

    /// Returns whether the set has `key`, whose home cell is `home` and whose `toCell` is `value`. The caller
    /// guarantees that `key` is not the zero key of cells as wide as `Key`.
    ///
    /// Most lookups end in the home cell, with the key or with an empty cell. One branch tests both, and the
    /// answer is the comparison with the key, so no branch has to guess whether the key is found: in lookups
    /// of keys of which a large part is not in the set, a branch for each outcome is mispredicted for many of
    /// them. With `check_two_cells_first`, the branch tests the home cell and the next one, where most
    /// lookups end in a set at most about half full. That pays when reading the next cell is cheap, that is,
    /// when the cells fit a cache.
    template <bool check_two_cells_first>
    static bool ALWAYS_INLINE hasNonZero(const Cell * table, size_t home, Key key, Cell value, Key smallest_key)
    {
        const Cell first = table[home];

        /// The branch is marked unpredictable, because the compiler splits it into a branch for each
        /// condition otherwise. Integer operations combine the conditions, because the compiler turns `&&`
        /// and `||` into branches. The rest of the chain is walked by a call that takes its start as
        /// arguments, so this function assigns no variable on the way to it: the compiler would turn such
        /// assignments into selects and drop the mark from the branch.
        if constexpr (check_two_cells_first)
        {
            const Cell second = table[home + 1];

            /// A key is never stored behind an empty home cell, so a second cell that holds the key has a
            /// first one that is not empty.
            const UInt8 in_first_two = UInt8(first == value) | UInt8(second == value);
            if (__builtin_unpredictable(in_first_two | UInt8(first == Cell{}) | UInt8(second == Cell{})))
                return in_first_two;
            return walkChain(table, home + 1, key, value, smallest_key);
        }
        else
        {
            const UInt8 in_home = UInt8(first == value);
            if (__builtin_unpredictable(in_home | UInt8(first == Cell{})))
                return in_home;
            return walkChain(table, home, key, value, smallest_key);
        }
    }

    /// Looks up the keys of `data` (see `containsBatch`).
    /// - With `check_two_cells_first`, a lookup checks the home cell and the next one with one branch (see
    ///   `hasNonZero`).
    /// - With `check_bounds`, a key outside the bounds of the set reads no cell.
    /// - With `reuse_previous`, a key equal to the key before it takes its answer.
    template <bool check_two_cells_first, bool check_bounds, bool reuse_previous>
    void lookUpBatch(std::span<const Key> data, std::span<UInt8> found) const
    {
        static_assert(check_bounds || !narrow);

        const size_t num_keys = data.size();

        /// Locals, so that the stores of the results cannot make the loop reload them. The keys are read
        /// through a pointer, so that the hardened `operator[]` of the span adds no check to the loop.
        const Key * __restrict keys = data.data();
        const Cell * __restrict table = cells.data();
        const size_t all_cells = num_cells;
        const Key smallest_key = min_key;
        const Key key_span = max_key - min_key;
        const bool has_zero = has_zero_key;
        UInt8 * __restrict result = found.data();

        const auto home_of = [&](Key key) ALWAYS_INLINE { return homeOf(Hashes::hash(key), all_cells); };

        const auto look_up = [&](size_t i, size_t home) ALWAYS_INLINE
        {
            const Key key = keys[i];
            if constexpr (reuse_previous)
            {
                if (i && key == keys[i - 1])
                {
                    result[i] = result[i - 1];
                    return;
                }
            }
            if constexpr (check_bounds)
            {
                /// One comparison: a key below the smallest one wraps around to above the span.
                if (common::subIgnoreOverflow(key, smallest_key) > key_span)
                {
                    result[i] = 0;
                    return;
                }
            }

            /// An empty cell holds 0, so the set keeps the key 0 apart. A narrow cell is never 0.
            if constexpr (!narrow)
            {
                if (key == Key{}) [[unlikely]]
                {
                    result[i] = has_zero;
                    return;
                }
            }
            result[i] = hasNonZero<check_two_cells_first>(table, home, key, toCell(key, smallest_key), smallest_key);
        };

        /// The ring holds the home cells of the keys ahead, so the hash of a key is settled before its lookup: the
        /// branch of the lookup then waits only for the cells, also after a branch that was mispredicted.
        DB::forEachWithPrefetch<prefetch_distance>(
            num_keys,
            [&](size_t i) ALWAYS_INLINE { return home_of(keys[i]); },
            [&](size_t home) ALWAYS_INLINE { prefetchHome(table, home); },
            look_up);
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

    /// Clears the cells of the bucket of `fill` before `end` that are not cleared yet. The thread is the first
    /// to write their pages, so it faults them in with one call.
    void clearCells(BucketFill & fill, size_t end)
    {
        if (fill.cleared_end >= end)
            return;
        Cell * const begin = cells.data() + fill.cleared_end;
        const size_t bytes = (end - fill.cleared_end) * sizeof(Cell);
        populatePages(begin, bytes);
        memset(static_cast<void *>(begin), 0, bytes);
        fill.cleared_end = end;
    }

    /// Clears `chain_clear_cells` more cells of a bucket whose cells end before `bucket_end`, as far as they go,
    /// for a chain that reached `cleared_end`, the first cell that is not cleared. Returns the first cell that
    /// is not cleared then, which is `cleared_end` when the bucket has no more cells.
    NO_INLINE size_t clearMoreCells(size_t cleared_end, size_t bucket_end)
    {
        const size_t new_end = std::min(bucket_end, cleared_end + chain_clear_cells);
        if (new_end == cleared_end)
            return cleared_end;
        memset(static_cast<void *>(cells.data() + cleared_end), 0, (new_end - cleared_end) * sizeof(Cell));
        return new_end;
    }

    /// Notes `key`, which found no cell before the end of the bucket of `fill`. The key may repeat one that
    /// was noted before, so the notes drop their repeats from time to time: the keys of the bucket can repeat
    /// far more often than the bucket has keys.
    static NO_INLINE void noteUnplacedKey(BucketFill & fill, Key key)
    {
        fill.unplaced_keys.push_back(key);
        if (fill.unplaced_keys.size() < fill.unplaced_keys_to_compact)
            return;
        sortAndDropRepeats(fill.unplaced_keys);
        fill.unplaced_keys_to_compact = std::max(min_unplaced_keys_to_compact, 2 * fill.unplaced_keys.size());
    }

    /// Notes `key`, which is not in the cells of the bucket of `fill` and takes none, because they hold as
    /// many keys as they take.
    static NO_INLINE void noteKeyOutOfCells(BucketFill & fill, Key key)
    {
        fill.out_of_cells = true;
        noteUnplacedKey(fill, key);
    }

    /// Inserts the keys that `for_each_chunk(consume)` passes into the cells of `region`, a region of the
    /// bucket of `fill`, which it clears first, and calls `on_new_key` for every key that takes a cell. A key
    /// takes its place in the order of its chain, and the keys of the chain from there on move one cell
    /// further. A chain may go on into the next regions of the bucket, whose cells it clears as it reaches
    /// them. At the end of the bucket, the last key of the chain leaves the cells (see `BucketFill`). Once
    /// the cells hold as many keys as they take, a key that is not in them is set aside.
    template <typename ForEachChunk, typename OnNewKey>
    void fillRegion(BucketFill & fill, size_t region, ForEachChunk && for_each_chunk, OnNewKey && on_new_key)
    {
        clearCells(fill, (region + 1) * layout.region_cells);
        for_each_chunk([&](const char * keys, size_t num_keys)
        {
            /// Locals: the stores into the cells would otherwise make the loop reload the fields.
            Cell * const table = cells.data();
            const size_t all_cells = num_cells;
            const size_t bucket_end = fill.end;
            const size_t max_stored_keys = fill.max_stored_keys;
            const Key smallest_key = min_key;
            size_t cleared_end = fill.cleared_end;
            size_t stored_keys = fill.stored_keys;

            for (size_t i = 0; i < num_keys; ++i)
            {
                if (i + prefetch_distance < num_keys)
                {
                    const Key next_key = unalignedLoad<Key>(keys + (i + prefetch_distance) * sizeof(Key));
                    DB::prefetchAddress</*for_write=*/true>(table + homeOf(Hashes::hash(next_key), all_cells));
                }

                const Key key = unalignedLoad<Key>(keys + i * sizeof(Key));
                chassert(regionOf(key, layout.num_regions) == region);
                chassert(min_key <= key && key <= max_key);
                if constexpr (!narrow)
                {
                    if (key == Key{}) [[unlikely]]
                    {
                        if (!fill.has_zero_key)
                        {
                            fill.has_zero_key = true;
                            on_new_key(key);
                        }
                        continue;
                    }
                }

                const Cell value = toCell(key, smallest_key);
                const UInt64 hash = Hashes::hash(key);
                for (size_t place = homeOf(hash, all_cells);; ++place)
                {
                    if (place == cleared_end) [[unlikely]]
                    {
                        cleared_end = clearMoreCells(cleared_end, bucket_end);
                        if (place == cleared_end)
                        {
                            noteUnplacedKey(fill, key);
                            break;
                        }
                    }
                    const Cell resident = table[place];
                    if (resident == value)
                        break;
                    if (resident == Cell{})
                    {
                        if (stored_keys >= max_stored_keys) [[unlikely]]
                        {
                            noteKeyOutOfCells(fill, key);
                            break;
                        }
                        table[place] = value;
                        ++stored_keys;
                        on_new_key(key);
                        break;
                    }
                    if (hashOfCell(resident, smallest_key) > hash)
                    {
                        if (stored_keys >= max_stored_keys) [[unlikely]]
                        {
                            noteKeyOutOfCells(fill, key);
                            break;
                        }

                        /// The key takes the cell, and the keys of the chain from there on move one cell
                        /// further, up to an empty cell or to the end of the bucket.
                        Cell moving = value;
                        while (true)
                        {
                            std::swap(moving, table[place]);
                            if (moving == Cell{})
                            {
                                ++stored_keys;
                                break;
                            }
                            ++place;
                            if (place == cleared_end) [[unlikely]]
                            {
                                cleared_end = clearMoreCells(cleared_end, bucket_end);
                                if (place == cleared_end)
                                {
                                    fill.moved_out_keys.push_back(toKey(moving, smallest_key));
                                    break;
                                }
                            }
                        }
                        on_new_key(key);
                        break;
                    }
                }
            }

            fill.cleared_end = cleared_end;
            fill.stored_keys = stored_keys;
        });
    }

    /// Ends the fill of `bucket`, whose regions have cleared all its cells: calls `on_new_key` for the keys
    /// that found no cell, each once, and leaves the keys set aside for `finishFill`.
    template <typename OnNewKey>
    void finishBucket(BucketFill & fill, size_t bucket, OnNewKey && on_new_key)
    {
        /// A key that found no cell may be one that left the cells before, which had its call then.
        ::sort(fill.moved_out_keys.begin(), fill.moved_out_keys.end(), comesBefore);
        sortAndDropRepeats(fill.unplaced_keys);
        DB::PODArray<Key> new_keys;
        std::set_difference(
            fill.unplaced_keys.begin(), fill.unplaced_keys.end(),
            fill.moved_out_keys.begin(), fill.moved_out_keys.end(),
            std::back_inserter(new_keys), comesBefore);
        for (const Key key : new_keys)
            on_new_key(key);

        FilledBucket & filled = filled_buckets[bucket];
        filled.stored_keys = fill.stored_keys;
        filled.out_of_cells = fill.out_of_cells;
        filled.passed_keys.resize(fill.moved_out_keys.size() + new_keys.size());
        std::merge(
            fill.moved_out_keys.begin(), fill.moved_out_keys.end(),
            new_keys.begin(), new_keys.end(),
            filled.passed_keys.begin(), comesBefore);

        /// Only the bucket of the zero key writes the flag.
        if (fill.has_zero_key)
            has_zero_key = true;
#if defined(DEBUG_OR_SANITIZER_BUILD)
        num_filled_buckets.fetch_add(1, std::memory_order_relaxed);
#endif
    }

    /// Puts the keys that passed the end of their bucket into the cells. The caller guarantees that no bucket
    /// ran out of cells. So the hashes of these keys are at least as large as those of the keys in the cells
    /// of their bucket, and smaller than those of the keys of the next bucket. They take the first cells of
    /// the next bucket in the order of their hashes, and each key that they find there moves on behind them,
    /// until the chain reaches an empty cell. The keys that wait for a cell are a queue in the order of their
    /// hashes: a key that leaves its cell has a hash at least as large as those that wait.
    void placePassedKeys()
    {
        const Key smallest_key = min_key;
        const size_t bucket_cells = num_cells >> layout.bucket_bits;
        DB::DequeWithMemoryTracking<Cell> waiting;
        for (size_t bucket = 0; bucket < filled_buckets.size(); ++bucket)
        {
            Cell * const table = cells.data();
            const size_t bucket_end = (bucket + 1) * bucket_cells;
            for (size_t place = bucket * bucket_cells; !waiting.empty() && place != bucket_end; ++place)
            {
                const Cell resident = table[place];
                table[place] = waiting.front();
                waiting.pop_front();
                if (resident != Cell{})
                    waiting.push_back(resident);
            }
            for (const Key key : filled_buckets[bucket].passed_keys)
                waiting.push_back(toCell(key, smallest_key));
        }

        /// The keys that pass the last home cell take the spare cells, of which the last one stays empty.
        if (waiting.size() >= spare_cells)
        {
            cells.reserve_exact(num_cells + waiting.size() + spare_cells);
            cells.resize_fill(num_cells + waiting.size() + spare_cells, Cell{});
        }
        std::copy(waiting.begin(), waiting.end(), cells.data() + num_cells);
    }

    /// Moves the `num_keys` keys of the cells and those set aside into a new array of the cells that
    /// `chooseLayout` gives for them, at least as many as now. The cells of a bucket and its keys set aside
    /// both come in the order of their hashes, and one bucket after another gives the keys of the set in that
    /// order, which is the order of their new cells: each key takes its home cell, or the cell behind the key
    /// before it.
    void moveToNewArray(size_t num_keys)
    {
        const Key smallest_key = min_key;
        const size_t new_num_cells = std::max(num_cells, chooseLayout(num_keys, layout.bucket_bits).numCells());
        DB::PODArray<Cell> new_cells;
        new_cells.resize_exact(new_num_cells + spare_cells);
        populatePages(new_cells.data(), new_cells.size() * sizeof(Cell));

        /// The first cell that no key has taken yet. The cells before it are final.
        size_t next_place = 0;
        size_t placed_keys = 0;
        const auto place_cell = [&](Cell cell, UInt64 hash)
        {
            const size_t place = std::max(homeOf(hash, new_num_cells), next_place);

            /// The array gets a cell for each key that is left, and its last cell stays empty.
            if (place + 1 >= new_cells.size()) [[unlikely]]
                new_cells.resize_exact(place + (num_keys - placed_keys) + spare_cells);
            Cell * const table = new_cells.data();
            std::fill(table + next_place, table + place, Cell{});
            table[place] = cell;
            next_place = place + 1;
            ++placed_keys;
        };

        const size_t bucket_cells = num_cells >> layout.bucket_bits;
        for (size_t bucket = 0; bucket < filled_buckets.size(); ++bucket)
        {
            const Cell * const table = cells.data();
            const DB::PODArray<Key> & passed_keys = filled_buckets[bucket].passed_keys;
            const Key * next_passed = passed_keys.begin();
            for (size_t place = bucket * bucket_cells; place < (bucket + 1) * bucket_cells; ++place)
            {
                if (table[place] == Cell{})
                    continue;

                /// The keys set aside with smaller hashes come before the key of the cell.
                const UInt64 hash = hashOfCell(table[place], smallest_key);
                for (; next_passed != passed_keys.end() && Hashes::hash(*next_passed) < hash; ++next_passed)
                    place_cell(toCell(*next_passed, smallest_key), Hashes::hash(*next_passed));
                place_cell(table[place], hash);
            }
            for (; next_passed != passed_keys.end(); ++next_passed)
                place_cell(toCell(*next_passed, smallest_key), Hashes::hash(*next_passed));
        }
        std::fill(new_cells.data() + next_place, new_cells.data() + new_cells.size(), Cell{});

        cells.swap(new_cells);
        num_cells = new_num_cells;
    }

    const Layout layout;

    /// Every key of the set lies between them.
    const Key min_key;
    const Key max_key;

    /// Whether lookups check that a key lies between them.
    const bool lookups_check_bounds;

    /// The cells: `num_cells` home cells and at least `spare_cells` behind them. A cell holds `toCell` of a
    /// key or 0.
    size_t num_cells;
    DB::PODArray<Cell> cells;

    /// Whether the set has the zero key, which cells as wide as `Key` cannot hold.
    bool has_zero_key = false;

    /// What the filled buckets left, until `finishFill`.
    DB::VectorWithMemoryTracking<FilledBucket> filled_buckets;
#if defined(DEBUG_OR_SANITIZER_BUILD)
    /// The buckets filled so far, which `finishFill` checks: a bucket left out would leave its cells unset.
    std::atomic<size_t> num_filled_buckets{0};
#endif

    size_t total_size = 0;
    size_t total_bytes = 0;
};
