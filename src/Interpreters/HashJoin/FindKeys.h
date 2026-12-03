#pragma once

#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/HashJoin/LookupMethod.h>

#include <type_traits>
#include <utility>

/// The key search of the hash join probe: `PrefetchingLookup`, and `findKeys`, which writes what any lookup method finds.
namespace DB::JoinProbe
{

/// Looks the keys up in row order, with the adaptive software prefetch of the probe.
struct PrefetchingLookup
{
    static constexpr bool retires_rows_in_order = true;
    template <HashJoin::Type, typename>
    static constexpr bool supports = true;

    template <HashJoin::Type TYPE, typename Maps, bool fast_path, bool row_list, typename OnRow>
    ALWAYS_INLINE static size_t run(const FindKeysArgs & args, OnRow && on_row)
    {
        return runOnMap<TYPE, Maps, fast_path, row_list>(args, args.rows.size, args.table.mapOf<TYPE, Maps>(), std::forward<OnRow>(on_row));
    }

    template <HashJoin::Type TYPE, typename Maps, bool fast_path, bool row_list, typename Map, typename OnRow>
    ALWAYS_INLINE static size_t runOnMap(const FindKeysArgs & args, size_t size, const Map & map, OnRow && on_row)
    {
        using KeyGetter = typename KeyGetterForType<TYPE, const Map>::Type;
        using FindResult = typename KeyGetter::FindResult;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

        chassert(row_list == (args.rows.rows != nullptr));
        decltype(auto) key_getter = keyGetterOf<KeyGetter, is_asof_join>(args);

        /// Locals, so that the stores in `on_row` do not make the loop reload them.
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
        {
            constexpr bool has_serial_cells = requires { map.serialCells(); };
            if constexpr (has_serial_cells && (TYPE == HashJoin::Type::fingerprint_key32 || TYPE == HashJoin::Type::fingerprint_key64))
                use_prefetch = args.enable_prefetch
                    && map.getBufferSizeInBytes() + args.table.lateFingerprintBytes() > getMinBytesForPrefetchInJoin();
            else
                use_prefetch = shouldUseJoinPrefetch(args.enable_prefetch, &map);
        }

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
                    map.prefetch(key_getter.getKeyHolder(row, pool));
                }
            });

        for (size_t i = 0; i < size; ++i)
        {
            if constexpr (can_prefetch)
                prefetcher.prefetchAt(i);

            const size_t ind = row_of(i);

            bool skip_row = false;
            if constexpr (!fast_path)
                skip_row = (prepared || skip_data) && skip_data[ind];

            const FindResult result = skip_row ? FindResult() : key_getter.findKey(map, ind, pool);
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

template <typename Maps>
using NumericFindResult = typename KeyGetterForType<HashJoin::Type::key64, const JoinMapOf<HashJoin::Type::key64, Maps>>::Type::FindResult;

template <typename Maps>
struct FingerprintHit
{
    size_t position = 0;
    NumericFindResult<Maps> result;
};

/// The loop for the physical map collects hits. The output code consumes each group and the misses between hits in row order.
/// Its concrete key width, tag comparison and bucket count do not instantiate separate join output loops.
template <typename Maps, bool fast_path, bool row_list>
void findFingerprintHits(
    const FindKeysArgs & args, bool may_stop, absl::FunctionRef<bool(std::span<const FingerprintHit<Maps>>, size_t)> consume);

struct FingerprintLookup
{
    static constexpr bool retires_rows_in_order = true;
    template <HashJoin::Type TYPE, typename Maps>
    static constexpr bool supports = TYPE == HashJoin::shared_fingerprint_probe && !std::is_same_v<Maps, HashJoin::MapsAsof>;

    template <HashJoin::Type TYPE, typename Maps, bool fast_path, bool row_list, typename OnRow>
    ALWAYS_INLINE static size_t run(const FindKeysArgs & args, OnRow && on_row)
    {
        static_assert(supports<TYPE, Maps>);
        using Result = NumericFindResult<Maps>;
        constexpr bool may_stop = std::is_same_v<decltype(on_row(size_t{}, size_t{}, std::declval<const Result &>())), bool>;
        size_t visited = 0;
        const Result missing;
        const auto emit = [&](const Result & result) ALWAYS_INLINE
        {
            const size_t i = visited++;
            const size_t ind = row_list ? args.rows.rows[i] : args.rows.first + i;
            if constexpr (may_stop)
                return on_row(i, ind, result);
            else
            {
                on_row(i, ind, result);
                return true;
            }
        };
        findFingerprintHits<Maps, fast_path, row_list>(
            args, may_stop,
            [&](std::span<const FingerprintHit<Maps>> hits, size_t end)
            {
                for (const auto & hit : hits)
                {
                    while (visited < hit.position)
                        if (!emit(missing))
                            return false;
                    if (!emit(hit.result))
                        return false;
                }
                while (visited < end)
                    if (!emit(missing))
                        return false;
                return true;
            });
        return visited;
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

    const auto of_type = [&]<HashJoin::Type TYPE, typename Method = Lookup>() -> FindKeysFn
    {
        if constexpr (!Method::template supports<TYPE, Maps>)
            return nullptr;
        else
        {
            const auto with = [&]<FindKeysMode m>() -> FindKeysFn
            {
                return fast_path ? &findKeys<TYPE, Maps, true, m, Method> : &findKeys<TYPE, Maps, false, m, Method>;
            };
            switch (mode)
            {
                case FindKeysMode::Words:
                    return with.template operator()<FindKeysMode::Words>();
                case FindKeysMode::WordsUpToRowLimit:
                    if constexpr (!Method::retires_rows_in_order)
                        return nullptr;
                    else if constexpr (maps_all)
                        return with.template operator()<FindKeysMode::WordsUpToRowLimit>();
                    break;
                case FindKeysMode::WordsAndKeyOffsetsUpToRowLimit:
                    if constexpr (!Method::retires_rows_in_order)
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
        APPLY_FOR_JOIN_BUILD_VARIANTS(M)
#undef M
#define M(TYPE) case HashJoin::Type::TYPE:
        APPLY_FOR_JOIN_FINGERPRINT_VARIANTS(M)
#undef M
        if constexpr (std::is_same_v<Lookup, PrefetchingLookup>)
            return of_type.template operator()<HashJoin::shared_fingerprint_probe, FingerprintLookup>();
        else
            return nullptr;
    }
    UNREACHABLE();
}

/// Instantiated in `FindKeysMaps*.cpp`, one file per map. An ASOF join takes only the single pass, so there is no instance
/// for `MapsAsof`.
extern template FindKeysFn selectFindKeys<HashJoin::MapsOne, PrefetchingLookup>(HashJoin::Type, FindKeysMode, bool);
extern template FindKeysFn selectFindKeys<HashJoin::MapsAll, PrefetchingLookup>(HashJoin::Type, FindKeysMode, bool);
extern template FindKeysFn selectFindKeys<HashJoin::MapsSet, PrefetchingLookup>(HashJoin::Type, FindKeysMode, bool);

}
