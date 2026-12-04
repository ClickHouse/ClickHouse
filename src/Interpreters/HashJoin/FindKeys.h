#pragma once

#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnsNumber.h>
#include <Interpreters/HashJoin/HashJoinTable.h>
#include <Interpreters/HashJoin/LookupMethod.h>
#include <Common/VectorWithMemoryTracking.h>

#include <type_traits>
#include <utility>

namespace DB::ErrorCodes
{
extern const int LOGICAL_ERROR;
}

/// The key search of the hash join probe: `PrefetchingLookup`, `DictionaryLookup`, and `findKeys`, which writes what any lookup
/// method finds.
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
        using Map = const JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, Map>::Type;
        using FindResult = typename KeyGetter::FindResult;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

        chassert(row_list == (args.rows.rows != nullptr));
        const Map & map = args.table.mapOf<TYPE, Maps>();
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
            use_prefetch = shouldUseJoinPrefetch(args.enable_prefetch, &map);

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

/// Looks up a `LowCardinality` key by its dictionary. It searches the key of each dictionary position at most once per block,
/// with the key getter of the map on the dictionary instead of on the key column, and every row takes the result of its
/// position. So a block with few distinct keys is not converted to a full column, and the keys of its rows are not hashed and
/// looked up one by one. The probe keeps the key `LowCardinality` only if `canSearchKeyByDictionary` holds for it, which also
/// guarantees that the dictionary has the column type that the key getter reads.
struct DictionaryLookup
{
    static constexpr bool retires_rows_in_order = true;

    /// The maps of one `String` key, see `canSearchKeyByDictionary`.
    template <HashJoin::Type TYPE, typename>
    static constexpr bool supports = isDictionarySearchMapType(TYPE);

    /// Whether the key of the disjunct `keys` with one key column, or with an ASOF key after it, is searched by its dictionary.
    static bool searches(HashJoin::Type key_type, const JoinOnKeyColumns & keys)
    {
        return !keys.key_columns.empty() && canSearchKeyByDictionary(key_type, *keys.key_columns[0]);
    }

    /// What the search keeps for the rows of a block, in `DisjunctState::key_getter`: the key getter on the dictionary, and
    /// for each dictionary position whether its key was searched and what the search found.
    template <typename KeyGetter, typename FindResult>
    struct State
    {
        KeyGetter key_getter;
        const IColumn & indexes;
        size_t index_size;
        PaddedPODArray<UInt8> searched;
        VectorWithMemoryTracking<FindResult> results;

        State(KeyGetter && key_getter_, const ColumnLowCardinality & column, size_t dictionary_size)
            : key_getter(std::move(key_getter_))
            , indexes(column.getIndexes())
            , index_size(column.getSizeOfIndexType())
            , searched(dictionary_size, 0)
            , results(dictionary_size)
        {
        }
    };

    template <typename KeyGetter, typename FindResult, bool is_asof_join>
    NO_INLINE static std::shared_ptr<void> makeState(const FindKeysArgs & args, const UInt8 * skip_data)
    {
        const auto & column = assert_cast<const ColumnLowCardinality &>(*args.keys().key_columns[0]);
        const IColumn * dictionary = column.getDictionary().getNestedNotNullableColumn().get();
        ColumnRawPtrs key_columns = args.keys().key_columns;
        key_columns[0] = dictionary;
        auto state = std::make_shared<State<KeyGetter, FindResult>>(
            createJoinKeyGetter<KeyGetter, is_asof_join>(key_columns, args.table.keySizes(), args.table.keyRange()),
            column,
            dictionary->size());
        if constexpr (PreparedKeyGetter<KeyGetter>)
        {
            const auto positions = reachedPositions(column, skip_data, dictionary->size());
            state->key_getter.prepareAscendingRows({positions.data(), positions.size()}, state->key_getter.skipOrAllSelected(nullptr));
        }
        return state;
    }

    template <HashJoin::Type TYPE, typename Maps, bool fast_path, bool row_list, typename OnRow>
    ALWAYS_INLINE static size_t run(const FindKeysArgs & args, OnRow && on_row)
    {
        using Map = const JoinMapOf<TYPE, Maps>;
        using KeyGetter = typename KeyGetterForType<TYPE, Map>::Type;
        using FindResult = typename KeyGetter::FindResult;
        constexpr bool is_asof_join = std::is_same_v<Maps, HashJoin::MapsAsof>;

        chassert(row_list == (args.rows.rows != nullptr));
        const UInt8 * skip_data = nullptr;
        if constexpr (!fast_path)
        {
            if (args.rows.size)
                skip_data = skipBytesOf(args);
        }

        std::shared_ptr<void> & kept = args.disjunct.key_getter;
        if (!kept)
            kept = makeState<KeyGetter, FindResult, is_asof_join>(args, skip_data);
        auto & state = *static_cast<State<KeyGetter, FindResult> *>(kept.get());

        const Map & map = args.table.mapOf<TYPE, Maps>();

        /// `canSearchKeyByDictionary` admits indexes of one or two bytes.
        switch (state.index_size)
        {
            case sizeof(UInt8):
                return searchRows<UInt8, fast_path, row_list>(args, map, state, skip_data, on_row);
            case sizeof(UInt16):
                return searchRows<UInt16, fast_path, row_list>(args, map, state, skip_data, on_row);
            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of index type for low cardinality column");
        }
    }

private:
    /// The dictionary positions, in increasing order, that a row of `column` reaches; with `skip`, only the rows where it is 0.
    NO_INLINE static PaddedPODArray<UInt64>
    reachedPositions(const ColumnLowCardinality & column, const UInt8 * skip, size_t dictionary_size)
    {
        PaddedPODArray<UInt8> reached(dictionary_size, 0);
        const auto mark = [&]<typename Index>()
        {
            const Index * indexes = assert_cast<const ColumnVector<Index> &>(column.getIndexes()).getData().data();
            if (!skip)
                for (size_t row = 0; row < column.size(); ++row)
                    reached[indexes[row]] = 1;
            else
                for (size_t row = 0; row < column.size(); ++row)
                    reached[indexes[row]] |= !skip[row];
        };
        /// `canSearchKeyByDictionary` admits indexes of one or two bytes.
        if (column.getSizeOfIndexType() == sizeof(UInt8))
            mark.template operator()<UInt8>();
        else
            mark.template operator()<UInt16>();
        PaddedPODArray<UInt64> positions;
        for (size_t position = 0; position < dictionary_size; ++position)
            if (reached[position])
                positions.push_back(position);
        return positions;
    }

    template <typename Index, bool fast_path, bool row_list, typename Map, typename KeyGetter, typename FindResult, typename OnRow>
    ALWAYS_INLINE static size_t searchRows(
        const FindKeysArgs & args, const Map & map, State<KeyGetter, FindResult> & state, const UInt8 * skip_data, OnRow & on_row)
    {
        /// Locals, so that the stores in `on_row` do not make the loop reload them.
        const Index * const indexes = assert_cast<const ColumnVector<Index> &>(state.indexes).getData().data();
        UInt8 * const searched = state.searched.data();
        FindResult * const results = state.results.data();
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
        const FindResult not_found;
        Arena pool;

        /// `on_row` can stop the search, at the row limit, only if it returns `bool`.
        constexpr bool can_stop_early = std::is_same_v<decltype(on_row(size_t{}, size_t{}, std::declval<const FindResult &>())), bool>;

        constexpr bool can_prefetch = join_prefetch_supported<KeyGetter, Map>;
        bool use_prefetch = false;
        if constexpr (can_prefetch)
            use_prefetch = shouldUseJoinPrefetch(args.enable_prefetch, &map);
        auto prefetcher = makeJoinPrefetcher(
            use_prefetch,
            size,
            [&](size_t k) ALWAYS_INLINE
            {
                if constexpr (can_prefetch)
                {
                    const size_t row = row_of(k);
                    if (!fast_path && skip_data && skip_data[row])
                        return;
                    const size_t position = indexes[row];
                    if (!searched[position])
                        map.prefetch(state.key_getter.getKeyHolder(position, pool));
                }
            });

        for (size_t i = 0; i < size; ++i)
        {
            if constexpr (can_prefetch)
                prefetcher.prefetchAt(i);

            const size_t ind = row_of(i);

            const FindResult * result = &not_found;
            if (fast_path || !skip_data || !skip_data[ind])
            {
                const size_t position = indexes[ind];
                if (!searched[position]) [[unlikely]]
                {
                    results[position] = state.key_getter.findKey(map, position, pool);
                    searched[position] = 1;
                }
                result = &results[position];
            }

            if constexpr (can_stop_early)
            {
                if (!on_row(i, ind, *result))
                    return i + 1;
            }
            else
                on_row(i, ind, *result);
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
