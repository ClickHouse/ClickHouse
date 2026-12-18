#pragma once

#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/HashJoin/LookupMethod.h>

#include <type_traits>
#include <utility>

/// The key search of the hash join probe: `PrefetchingLookup`, and `findKeys`, which writes what any lookup method finds.
namespace DB::JoinProbe
{

/// Use `BucketCells` to avoid reading the grower and checking the Robin Hood mode for every key.
template <typename Map>
struct LinearBucketFinder
{
    using Cell = typename Map::cell_type;

    const Map & map;
    const typename Map::BucketCells * buckets = map.bucket_cells.data();
    const size_t * prefixes = map.bucket_cells_prefix.data();

    /// Reuse the prefix to avoid summing all bucket sizes for each batch.
    [[nodiscard]] size_t getBufferSizeInBytes() const
    {
        const auto & last = buckets[Map::MAX_BUCKET];
        return (prefixes[Map::MAX_BUCKET] + last.mask + 1) * sizeof(Cell);
    }

    template <typename KeyHolder>
    ALWAYS_INLINE void prefetch(KeyHolder && key_holder) const
    {
        const size_t hash = map.hash(keyHolderGetKey(key_holder));
        const auto & bucket = buckets[Map::getBucketFromHash(hash)];
        __builtin_prefetch(bucket.cells + (hash & bucket.mask));
        keyHolderDiscardKey(key_holder);
    }

    /// Reuse the bucket to avoid rehashing a hit for its offset. The zero key lives outside the bucket buffer.
    [[nodiscard]] ALWAYS_INLINE std::pair<const Cell *, size_t> findWithOffset(const typename Map::key_type & key) const
    {
        constexpr HashTableNoState state{};
        const size_t hash = map.hash(key);
        if (Cell::isZero(key, state)) [[unlikely]]
            return {map.find(key, hash), 0};

        const size_t index = Map::getBucketFromHash(hash);
        const auto & bucket = buckets[index];
        const Cell * cell = bucket.cells + (hash & bucket.mask);
        while (!cell->isZero(state))
        {
            if (cell->keyEquals(key, hash, state))
                return {cell, prefixes[index] + static_cast<size_t>(cell - bucket.cells) + 1};
            cell = bucket.cells + ((cell - bucket.cells + 1) & bucket.mask);
        }
        return {nullptr, 0};
    }
};

/// Looks the keys up in row order, with the adaptive software prefetch of the probe.
struct PrefetchingLookup
{
    static constexpr bool retires_rows_in_order = true;
    template <HashJoin::Type, typename>
    static constexpr bool supports = true;

    template <HashJoin::Type TYPE, typename Maps, bool fast_path, bool row_list, typename OnRow>
    ALWAYS_INLINE static size_t run(const FindKeysArgs & args, OnRow && on_row)
    {
        using Map = JoinMapOf<TYPE, Maps>;
        const Map & map = args.table.mapOf<TYPE, Maps>();
        if constexpr (Map::NUM_BUCKETS > 1 && !is_partitioned_fixed_table<Map>)
        {
            if (!args.table.hasRobinHoodBuckets())
                return runWith<TYPE, Maps, fast_path, row_list>(args, LinearBucketFinder<Map>{map}, on_row);
        }
        return runWith<TYPE, Maps, fast_path, row_list>(args, map, on_row);
    }

private:
    template <HashJoin::Type TYPE, typename Maps, bool fast_path, bool row_list, typename Finder, typename OnRow>
    ALWAYS_INLINE static size_t runWith(const FindKeysArgs & args, const Finder & finder, OnRow & on_row)
    {
        using Map = JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, const Map>::Type;
        using FindResult = typename KeyGetter::FindResult;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

        chassert(row_list == (args.rows.rows != nullptr));
        decltype(auto) key_getter = keyGetterOf<KeyGetter, is_asof_join>(args);

        /// Locals, so that the stores in `on_row` do not make the loop reload them.
        const size_t size = args.rows.size;
        const size_t first [[maybe_unused]] = args.rows.first;
        const UInt64 * const list [[maybe_unused]] = args.rows.rows;
        const auto row_of = [&](size_t i) ALWAYS_INLINE -> size_t
        {
            if constexpr (row_list)
                return list[i];
            else
                return first + i;
        };

        const UInt8 * skip_data = nullptr;
        if constexpr (!fast_path)
        {
            if (size)
                skip_data = skipBytesOf(args);
        }

        Arena pool;

        constexpr bool can_prefetch = join_prefetch_supported<KeyGetter, Map>;

        bool use_prefetch = false;
        if constexpr (can_prefetch)
            use_prefetch = shouldUseJoinPrefetch(args.enable_prefetch, &finder);

        /// `on_row` can stop the search, at the row limit, only if it returns `bool`.
        constexpr bool can_stop_early = std::is_same_v<decltype(on_row(size_t{}, size_t{}, std::declval<const FindResult &>())), bool>;

        /// A prepared key getter builds the keys of many rows at once, and builds no key for a row that its skip bytes mark.
        /// So this loop always gives it skip bytes. Its keys are prepared before the prefetcher is created, so that the
        /// prefetcher times only the lookups when it measures its look-ahead.
        constexpr bool prepared = PreparedKeyGetter<KeyGetter>;
        if constexpr (prepared)
        {
            skip_data = key_getter.skipOrAllSelected(skip_data);
            if constexpr (row_list)
                key_getter.prepareAscendingRows({list, size}, skip_data);
            else
                /// A search that can stop early and starts after the first row of the block is a later batch of a call, or
                /// the rest of a block that the row limit cut. Such a search is likely to stop early, so its chunks start
                /// small.
                key_getter.prepareRange({first, first + size}, skip_data, can_stop_early && first != 0);
        }

        auto prefetcher = makeJoinPrefetcher(
            use_prefetch,
            size,
            [&](size_t k) ALWAYS_INLINE
            {
                if constexpr (can_prefetch)
                {
                    const size_t row = row_of(k);
                    if (prepared && !fast_path && skip_data[row])
                        return;
                    finder.prefetch(key_getter.getKeyHolder(row, pool));
                }
            });

        const auto find_key = [&](size_t row) ALWAYS_INLINE -> FindResult
        {
            if constexpr (std::is_same_v<Finder, Map>)
                return key_getter.findKey(finder, row, pool);
            else
            {
                static_assert(!KeyGetter::has_range_check && !KeyGetter::has_pre_computed_hashes && FindResult::has_offset);
                auto && key_holder = key_getter.getKeyHolder(row, pool);
                const auto [cell, offset] = finder.findWithOffset(keyHolderGetKey(key_holder));
                keyHolderDiscardKey(key_holder);
                if constexpr (KeyGetter::has_mapped)
                    return FindResult(cell ? &cell->getMapped() : nullptr, cell != nullptr, offset);
                else
                    return FindResult(cell != nullptr, offset);
            }
        };

        for (size_t i = 0; i < size; ++i)
        {
            if constexpr (can_prefetch)
                prefetcher.prefetchAt(i);

            const size_t ind = row_of(i);

            bool skip_row = false;
            if constexpr (!fast_path)
                skip_row = (prepared || skip_data) && skip_data[ind];

            const FindResult result = skip_row ? FindResult() : find_key(ind);
            if constexpr (can_stop_early)
            {
                if (!on_row(i, ind, result))
                    return i + 1;
            }
            else
                on_row(i, ind, result);
        }
        return size;
    }
};

template <typename Maps, typename FindResult>
ALWAYS_INLINE MatchWord matchWordOf(const FindResult & result)
{
    if (!result.isFound())
        return 0;
    if constexpr (std::is_same_v<Maps, HashJoin::MapsAsof>)
        return reinterpret_cast<UInt64>(result.getMapped().get());
    else if constexpr (SetJoinMaps<Maps>)
        return 1;
    else if constexpr (std::is_same_v<Maps, HashJoin::MapsAll>)
        return result.getMapped().word;
    else
        return result.getMapped().encode();
}

/// Writes only the slots of the rows that `Lookup` visits, when it visits them, so `Lookup` may visit the rows in any order.
template <HashJoin::Type TYPE, typename Maps, bool fast_path, FindKeysMode mode, LookupMethod Lookup>
NO_INLINE size_t findKeys(const FindKeysArgs & args)
{
    constexpr bool row_list = mode == FindKeysMode::WordsOfRowList;
    constexpr bool records_key_offsets = mode == FindKeysMode::WordsAndKeyOffsetsUpToRowLimit;
    constexpr bool up_to_row_limit = mode == FindKeysMode::WordsUpToRowLimit || mode == FindKeysMode::WordsAndKeyOffsetsUpToRowLimit;
    static_assert(!up_to_row_limit || std::is_same_v<Maps, HashJoin::MapsAll>, "Only a `RowRefList` word holds several rows");
    static_assert(!up_to_row_limit || Lookup::retires_rows_in_order, "The row limit counts the output in row order");

    /// Locals, so that the stores through them do not make the loop reload them.
    MatchWord * const words = args.words;
    size_t * const key_offsets [[maybe_unused]] = args.key_offsets;
    const size_t base [[maybe_unused]] = args.base;
    [[maybe_unused]] size_t output_rows_left = args.max_output_rows;

    return Lookup::template run<TYPE, Maps, fast_path, row_list>(
        args,
        [&](size_t i, size_t ind [[maybe_unused]], const auto & result) ALWAYS_INLINE
        {
            /// A range starts at block row `base`, so the position `i` of a row is its slot.
            const size_t slot = row_list ? ind - base : i;
            const MatchWord word = matchWordOf<Maps>(result);
            words[slot] = word;
            if constexpr (records_key_offsets)
                key_offsets[slot] = result.isFound() ? result.getOffset() : 0;
            if constexpr (up_to_row_limit)
            {
                /// The row count in a word saturates at `RowRefList::COUNT_SAT`, so for a key with more rows it is too low. The
                /// search may then look up more rows than it needs, but the match step still stops at the limit.
                const size_t found_rows = refWordIsInline(word) ? 1 : (word >> RowRefList::COUNT_SHIFT) & RowRefList::COUNT_SAT;
                if (found_rows >= output_rows_left)
                    return false;
                output_rows_left -= found_rows;
                return true;
            }
        });
}

/// See `LookupMethod.h`. Only `MapsAll` records key offsets and stops at the row limit.
template <typename Maps, LookupMethod Lookup>
FindKeysFn selectFindKeys(HashJoin::Type key_type, FindKeysMode mode, bool fast_path)
{
    constexpr bool maps_all = std::is_same_v<Maps, HashJoin::MapsAll>;

    const auto of_type = [&]<HashJoin::Type TYPE>() -> FindKeysFn
    {
        if constexpr (!Lookup::template supports<TYPE, Maps>)
            return nullptr;
        else
        {
            const auto with = [&]<FindKeysMode m>() -> FindKeysFn
            {
                return fast_path ? &findKeys<TYPE, Maps, true, m, Lookup> : &findKeys<TYPE, Maps, false, m, Lookup>;
            };
            switch (mode)
            {
                case FindKeysMode::Words:
                    return with.template operator()<FindKeysMode::Words>();
                case FindKeysMode::WordsUpToRowLimit:
                    if constexpr (!Lookup::retires_rows_in_order)
                        return nullptr;
                    else if constexpr (maps_all)
                        return with.template operator()<FindKeysMode::WordsUpToRowLimit>();
                    break;
                case FindKeysMode::WordsAndKeyOffsetsUpToRowLimit:
                    if constexpr (!Lookup::retires_rows_in_order)
                        return nullptr;
                    else if constexpr (maps_all)
                        return with.template operator()<FindKeysMode::WordsAndKeyOffsetsUpToRowLimit>();
                    break;
                case FindKeysMode::WordsOfRowList:
                    return with.template operator()<FindKeysMode::WordsOfRowList>();
            }
            UNREACHABLE();
        }
    };

    switch (key_type)
    {
#define M(TYPE) \
    case HashJoin::Type::TYPE: \
        return of_type.template operator()<HashJoin::Type::TYPE>();
        APPLY_FOR_JOIN_VARIANTS(M)
#undef M
    }
    UNREACHABLE();
}

/// Instantiated in `FindKeysMaps*.cpp`, one file per map. An ASOF join takes only the single pass, so there is no instance
/// for `MapsAsof`.
extern template FindKeysFn selectFindKeys<HashJoin::MapsOne, PrefetchingLookup>(HashJoin::Type, FindKeysMode, bool);
extern template FindKeysFn selectFindKeys<HashJoin::MapsAll, PrefetchingLookup>(HashJoin::Type, FindKeysMode, bool);
extern template FindKeysFn selectFindKeys<HashJoin::MapsSet, PrefetchingLookup>(HashJoin::Type, FindKeysMode, bool);

}
