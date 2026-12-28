#pragma once

#include <base/arithmeticOverflow.h>
#include <base/demangle.h>
#include <base/getL2CacheSize.h>
#include <Common/HashTable/HashTable.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/ColumnsHashing/HashMethod.h>
#include <Common/HashTable/Prefetching.h>
#include <Common/ColumnsHashingImpl.h>
#include <Common/Arena.h>
#include <Common/CacheBase.h>
#include <Common/SipHash.h>
#include <Common/CurrentMetrics.h>
#include <Common/assert_cast.h>
#include <base/unaligned.h>

#include <Columns/ColumnLowCardinality.h>

#include <Core/Defines.h>
#include <algorithm>
#include <bit>
#include <cstring>
#include <limits>
#include <memory>
#include <Common/HashTable/Hash.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace ColumnsHashing
{

/// Cache stores dictionaries and saved_hash per dictionary key.
class LowCardinalityDictionaryCache : public HashMethodContext
{
public:
    /// Will assume that dictionaries with same hash has the same keys.
    /// Just in case, check that they have also the same size.
    struct DictionaryKey
    {
        UInt128 hash;
        UInt64 size;

        bool operator== (const DictionaryKey & other) const { return hash == other.hash && size == other.size; }
    };

    struct DictionaryKeyHash
    {
        size_t operator()(const DictionaryKey & key) const
        {
            SipHash hash;
            hash.update(key.hash);
            hash.update(key.size);
            return hash.get64();
        }
    };

    struct CachedValues
    {
        /// Store ptr to dictionary to be sure it won't be deleted.
        ColumnPtr dictionary_holder;
        /// Hashes for dictionary keys.
        std::span<const UInt64> saved_hash;
    };

    using CachedValuesPtr = std::shared_ptr<CachedValues>;

    explicit LowCardinalityDictionaryCache(const HashMethodContextSettings & settings)
        : simple_count(settings.simple_count)
        , cache(CurrentMetrics::end(), CurrentMetrics::end(), settings.max_threads)
    {}

    /// See `HashMethodContextSettings::simple_count`.
    const bool simple_count;

    CachedValuesPtr get(const DictionaryKey & key) { return cache.get(key); }
    void set(const DictionaryKey & key, const CachedValuesPtr & mapped) { cache.set(key, mapped); }

private:
    using Cache = CacheBase<DictionaryKey, CachedValues, DictionaryKeyHash>;
    Cache cache;
};

/// Single low cardinality column.
template <typename SingleColumnMethod, typename Mapped, bool use_cache>
struct HashMethodSingleLowCardinalityColumn : public SingleColumnMethod
{
    using Base = SingleColumnMethod;

    enum class VisitValue : uint8_t
    {
        Empty = 0,
        Found = 1,
        NotFound = 2,
    };

    static constexpr bool has_mapped = !std::is_same_v<Mapped, void>;
    using EmplaceResult = typename Base::EmplaceResult;
    using FindResult = columns_hashing_impl::FindResultImpl<Mapped>;

    static constexpr bool has_cheap_key_calculation = Base::has_cheap_key_calculation;
    static constexpr bool has_cheap_key_holder = Base::has_cheap_key_holder;
    static constexpr bool has_pre_computed_hashes = Base::has_pre_computed_hashes;

    static HashMethodContextPtr createContext(const HashMethodContextSettings & settings)
    {
        return std::make_shared<LowCardinalityDictionaryCache>(settings);
    }

    ColumnRawPtrs key_columns;
    const IColumn * positions = nullptr;
    size_t size_of_index_type = 0;

    /// saved hash is from current column or from cache. Dictionary positions outside it have no
    /// saved hash and are hashed from the key.
    std::span<const UInt64> saved_hash;
    /// Hold dictionary in case saved_hash is from cache to be sure it won't be deleted.
    ColumnPtr dictionary_holder;

    /// Cache AggregateDataPtr for current column in order to decrease the number of hash table usages.
    columns_hashing_impl::MappedCache<Mapped> mapped_cache;
    PaddedPODArray<VisitValue> visit_cache;

    PaddedPODArray<UInt64> filled_visit_cache_indexes;

    /// With the inline count the mapped value is the counter itself, so no copy of it may be handed out:
    /// `emplaceKey` and `findKey` then return the table cell and never fill `mapped_cache` or `visit_cache`.
    /// The inline count runs only through `StateNoCache`, so the cached state has it off at compile time.
    bool mapped_in_table_only = false;

    [[nodiscard]] ALWAYS_INLINE bool mappedInTableOnly() const { return !use_cache && mapped_in_table_only; }

    /// Scratch of `forEachPositionCount`: per dictionary position, the row count (zero between calls) and the
    /// first row relative to the range, plus the positions a call counted.
    PaddedPODArray<UInt32> position_counts;
    PaddedPODArray<UInt32> position_first_rows;
    PaddedPODArray<UInt32> counted_positions;

    /// `emplaceKey` calls this before it changes the hash table, so that if `emplaceKey` throws, the table has no key whose
    /// insertion the caller never saw. An index left for a position that stays `Empty` is harmless to `resetCache`.
    ALWAYS_INLINE void addFilledVisitIndex(size_t index)
    {
        if (visit_cache[index] == VisitValue::Empty)
            filled_visit_cache_indexes.push_back(index);
    }

    ALWAYS_INLINE void setVisited(size_t index, VisitValue value)
    {
        addFilledVisitIndex(index);
        visit_cache[index] = value;
    }

    /// If initialized column is nullable.
    bool is_nullable = false;

    static const ColumnLowCardinality & getLowCardinalityColumn(const IColumn * column)
    {
        const auto * low_cardinality_column = typeid_cast<const ColumnLowCardinality *>(column);
        if (!low_cardinality_column)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid aggregation key type for HashMethodSingleLowCardinalityColumn method. "
                            "Excepted LowCardinality, got {}", column->getName());
        return *low_cardinality_column;
    }

    /// The range is not forwarded to the base: the base is built over the dictionary's nested column,
    /// whose rows are dictionary entries rather than block rows.
    HashMethodSingleLowCardinalityColumn(
        const ColumnRawPtrs & key_columns_low_cardinality, const Sizes & key_sizes, const HashMethodContextPtr & context, RowRange /*rows*/ = {})
        : Base({getLowCardinalityColumn(key_columns_low_cardinality[0]).getDictionary().getNestedNotNullableColumn().get()}, key_sizes, context)
    {
        const auto * column = &getLowCardinalityColumn(key_columns_low_cardinality[0]);

        if (!context)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cache wasn't created for HashMethodSingleLowCardinalityColumn");

        auto * lcd_cache = typeid_cast<LowCardinalityDictionaryCache *>(context.get());
        if constexpr (use_cache)
        {
            if (!lcd_cache)
            {
                const auto & cached_val = *context;
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid type for HashMethodSingleLowCardinalityColumn cache: {}",
                                demangle(typeid(cached_val).name()));
            }
        }

        if constexpr (has_mapped && !use_cache)
            mapped_in_table_only = lcd_cache && lcd_cache->simple_count;
        else
            chassert(!lcd_cache || !lcd_cache->simple_count);

        /// The dictionary cache shares hashes, never mapped values, so the inline count keeps it.
        const bool use_dictionary_cache = use_cache || mappedInTableOnly();

        const auto * dict = column->getDictionary().getNestedNotNullableColumn().get();
        is_nullable = column->getDictionary().nestedColumnIsNullable();
        key_columns = {dict};
        const bool is_shared_dict = column->isSharedDictionary();

        typename LowCardinalityDictionaryCache::DictionaryKey dictionary_key{};
        typename LowCardinalityDictionaryCache::CachedValuesPtr cached_values;

        if (is_shared_dict)
        {
            dictionary_key = {column->getDictionary().getHash(), dict->size()};
            if (use_dictionary_cache)
                cached_values = lcd_cache->get(dictionary_key);
        }

        if (cached_values)
        {
            saved_hash = cached_values->saved_hash;
            dictionary_holder = cached_values->dictionary_holder;
        }
        else
        {
            saved_hash = column->getDictionary().tryGetSavedHash();
            dictionary_holder = column->getDictionaryPtr();

            if (use_dictionary_cache)
            {
                if (is_shared_dict)
                {
                    cached_values = std::make_shared<typename LowCardinalityDictionaryCache::CachedValues>();
                    cached_values->saved_hash = saved_hash;
                    cached_values->dictionary_holder = dictionary_holder;

                    lcd_cache->set(dictionary_key, cached_values);
                }
            }
        }

        if constexpr (has_mapped)
        {
            if (!mappedInTableOnly())
                mapped_cache.resize(key_columns[0]->size());
        }

        visit_cache.assign(key_columns[0]->size(), VisitValue::Empty);

        size_of_index_type = column->getSizeOfIndexType();
        positions = column->getIndexesPtr().get();
    }

    ALWAYS_INLINE void resetCache()
    {
        Base::resetCache();

        if (filled_visit_cache_indexes.size() > visit_cache.size() / 4)
            std::fill(visit_cache.begin(), visit_cache.end(), VisitValue::Empty);
        else
            for (UInt64 index : filled_visit_cache_indexes)
                visit_cache[index] = VisitValue::Empty;

        filled_visit_cache_indexes.clear();
    }

    [[nodiscard]] ALWAYS_INLINE size_t getIndexAt(size_t row) const
    {
        switch (size_of_index_type)
        {
            case sizeof(UInt8): return assert_cast<const ColumnUInt8 *>(positions)->getElement(row);
            case sizeof(UInt16): return assert_cast<const ColumnUInt16 *>(positions)->getElement(row);
            case sizeof(UInt32): return assert_cast<const ColumnUInt32 *>(positions)->getElement(row);
            case sizeof(UInt64): return assert_cast<const ColumnUInt64 *>(positions)->getElement(row);
            default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of index type for low cardinality column.");
        }
    }

    /// Get the key holder from the key columns for insertion into the hash table.
    ALWAYS_INLINE auto getKeyHolder(size_t row, Arena & pool) const
    {
        return Base::getKeyHolder(getIndexAt(row), pool);
    }

    /// Resolves the source row through the dictionary before exposing the base method's padded key bytes.
    /// Like `getKeyHolder`, it does not handle the `NULL` sentinel at dictionary index 0: the caller must
    /// check `isNullAt` first. The adaptive aggregator, which uses it, rejects `LowCardinality` keys in
    /// `adaptiveAggregatorRejectionReason`.
    [[nodiscard]] std::string_view getKeyBytes(size_t row) const
        requires requires (const Base & base) { base.getKeyBytes(row); }
    {
        return Base::getKeyBytes(getIndexAt(row));
    }

    template <typename Data>
    ALWAYS_INLINE EmplaceResult emplaceKey(Data & data, size_t row_, Arena & pool)
    {
        size_t row = getIndexAt(row_);

        if (is_nullable && row == 0)
        {
            if (!mappedInTableOnly())
                addFilledVisitIndex(row);
            bool has_null_key = data.hasNullKeyData();
            data.hasNullKeyData() = true;

            if constexpr (has_mapped)
            {
                if (mappedInTableOnly())
                    return EmplaceResult(data.getNullKeyData(), data.getNullKeyData(), !has_null_key);
                visit_cache[row] = VisitValue::Found;
                return EmplaceResult(data.getNullKeyData(), mapped_cache[0], !has_null_key);
            }
            else
            {
                visit_cache[row] = VisitValue::Found;
                return EmplaceResult(!has_null_key);
            }
        }

        if (visit_cache[row] == VisitValue::Found)
        {
            if constexpr (has_mapped)
                return EmplaceResult(mapped_cache[row], mapped_cache[row], false);
            else
                return EmplaceResult(false);
        }

        if (!mappedInTableOnly())
            addFilledVisitIndex(row);
        auto key_holder = getKeyHolder(row_, pool);
        auto key = keyHolderGetKey(key_holder);

        bool inserted = false;
        typename Data::LookupResult it;
        if (row < saved_hash.size())
            data.emplace(key_holder, it, inserted, saved_hash[row]);
        else
            data.emplace(key_holder, it, inserted);

        if constexpr (has_mapped)
        {
            auto & mapped = it->getMapped();
            if (inserted)
            {
                new (&mapped) Mapped();
            }
            if (mappedInTableOnly())
                return EmplaceResult(mapped, mapped, inserted, std::move(key));
            visit_cache[row] = VisitValue::Found;
            mapped_cache[row] = mapped;
            return EmplaceResult(mapped, mapped_cache[row], inserted, std::move(key));
        }
        else
        {
            visit_cache[row] = VisitValue::Found;
            return EmplaceResult(inserted);
        }
    }

    /// Calls `f(row)` for the rows of [row_begin, row_end) whose position `emplaceKey` has not found since `resetCache`.
    /// For the other rows `emplaceKey` returns the cached result, which is never inserted.
    template <typename F>
    ALWAYS_INLINE void forEachRowOfNewPosition(size_t row_begin, size_t row_end, F && f)
    {
        const auto for_each_row = [&]<typename Index>(PaddedSpan<const Index> indexes)
        {
            const Index * index_data = indexes.data();
            const VisitValue * visited = visit_cache.data();
            for (size_t row = row_begin; row < row_end; ++row)
            {
                if (visited[index_data[row]] != VisitValue::Found) [[unlikely]]
                {
                    f(row);
                    visited = visit_cache.data();
                }
            }
        };

        switch (size_of_index_type)
        {
            case sizeof(UInt8): for_each_row(assert_cast<const ColumnUInt8 &>(*positions).getData()); return;
            case sizeof(UInt16): for_each_row(assert_cast<const ColumnUInt16 &>(*positions).getData()); return;
            case sizeof(UInt32): for_each_row(assert_cast<const ColumnUInt32 &>(*positions).getData()); return;
            case sizeof(UInt64): for_each_row(assert_cast<const ColumnUInt64 &>(*positions).getData()); return;
            default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of index type for low cardinality column.");
        }
    }

    ALWAYS_INLINE bool isNullAt(size_t i)
    {
        if (!is_nullable)
            return false;

        return getIndexAt(i) == 0;
    }

    /// Whether a row of the block may have the NULL key, which `isNullAt` tells row by row: a nullable
    /// dictionary may map any row to it. False means that no row has it.
    [[nodiscard]] ALWAYS_INLINE bool mayHaveNullRows() const { return is_nullable; }

    template <typename Data>
    ALWAYS_INLINE FindResult findKey(Data & data, size_t row_, Arena & pool)
    {
        size_t row = getIndexAt(row_);

        if (is_nullable && row == 0)
        {
            if constexpr (has_mapped)
                return FindResult(data.hasNullKeyData() ? &data.getNullKeyData() : nullptr, data.hasNullKeyData(), 0);
            else
                return FindResult(data.hasNullKeyData(), 0);
        }

        if (visit_cache[row] != VisitValue::Empty)
        {
            if constexpr (has_mapped)
                return FindResult(&mapped_cache[row], visit_cache[row] == VisitValue::Found, 0);
            else
                return FindResult(visit_cache[row] == VisitValue::Found, 0);
        }

        auto key_holder = getKeyHolder(row_, pool);

        typename Data::LookupResult it;
        if (row < saved_hash.size())
            it = data.find(keyHolderGetKey(key_holder), saved_hash[row]);
        else
            it = data.find(keyHolderGetKey(key_holder));

        bool found = it;

        size_t offset = 0;

        if constexpr (FindResult::has_offset)
            offset = found ? data.offsetInternal(it) : 0;

        if constexpr (has_mapped)
        {
            if (mappedInTableOnly())
                return FindResult(found ? &it->getMapped() : nullptr, found, offset);
        }

        setVisited(row, found ? VisitValue::Found : VisitValue::NotFound);

        if constexpr (has_mapped)
        {
            if (found)
                mapped_cache[row] = it->getMapped();
            return FindResult(&mapped_cache[row], found, offset);
        }
        else
            return FindResult(found, offset);
    }

    /// Whether `forEachPositionCount` can count the rows [row_begin, row_end) in its 32-bit scratch.
    [[nodiscard]] bool canCountPositions(size_t row_begin, size_t row_end) const
    {
        return size_of_index_type < sizeof(UInt64) && row_end - row_begin <= std::numeric_limits<UInt32>::max();
    }

    /// Calls `f(first_row, count)` once for every dictionary position that the rows [row_begin, row_end)
    /// reference, in the order of their first rows, with the number of those rows. Requires `canCountPositions`.
    /// With `skip_marked_rows`, the rows whose `skip_rows` byte is set are not counted.
    template <bool skip_marked_rows = false, typename F>
    void forEachPositionCount(size_t row_begin, size_t row_end, F && f, const UInt8 * skip_rows = nullptr)
    {
        const size_t dictionary_size = key_columns[0]->size();
        if (position_counts.size() < dictionary_size)
        {
            position_counts.resize_fill(dictionary_size, 0);
            position_first_rows.resize(dictionary_size);
        }

        counted_positions.clear();
        const auto count_rows = [&](const auto & indexes)
        {
            const auto count_row = [&](size_t row)
            {
                const auto position = indexes[row];
                const UInt32 old_count = position_counts[position];
                ++position_counts[position];
                if (old_count == 0)
                {
                    position_first_rows[position] = static_cast<UInt32>(row - row_begin);
                    counted_positions.push_back(static_cast<UInt32>(position));
                }
            };

            size_t row = row_begin;
            if constexpr (skip_marked_rows)
            {
                for (; row + 64 <= row_end; row += 64)
                    for (UInt64 kept = ~bytes64MaskToBits64Mask(skip_rows + row); kept; kept &= kept - 1)
                        count_row(row + std::countr_zero(kept));
            }
            for (; row < row_end; ++row)
            {
                if constexpr (skip_marked_rows)
                {
                    if (skip_rows[row])
                        continue;
                }
                count_row(row);
            }
        };

        switch (size_of_index_type)
        {
            case sizeof(UInt8): count_rows(assert_cast<const ColumnUInt8 &>(*positions).getData()); break;
            case sizeof(UInt16): count_rows(assert_cast<const ColumnUInt16 &>(*positions).getData()); break;
            case sizeof(UInt32): count_rows(assert_cast<const ColumnUInt32 &>(*positions).getData()); break;
            default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of index type for counting low cardinality positions.");
        }

        for (const UInt32 position : counted_positions)
        {
            const UInt32 count = position_counts[position];
            position_counts[position] = 0;
            f(row_begin + position_first_rows[position], count);
        }
    }

    template <typename Data>
    ALWAYS_INLINE size_t getHash(const Data & data, size_t row, Arena & pool)
    {
        row = getIndexAt(row);
        if (row < saved_hash.size())
            return saved_hash[row];

        return Base::getHash(data, row, pool);
    }
};

/// Hash the indexes of a `LowCardinality` column whose dictionary was verified to be
/// the only dictionary for its `MergeTree` part. The hash table always stores `UInt64`
/// keys so all index widths share one method.
template <typename Value, typename Mapped, bool use_cache>
struct HashMethodSingleLowCardinalityDictionaryIndex
    : public columns_hashing_impl::HashMethodBase<
          HashMethodSingleLowCardinalityDictionaryIndex<Value, Mapped, use_cache>,
          Value,
          Mapped,
          use_cache>
{
    using Self = HashMethodSingleLowCardinalityDictionaryIndex<Value, Mapped, use_cache>;
    using Base = columns_hashing_impl::HashMethodBase<Self, Value, Mapped, use_cache>;

    static constexpr bool has_cheap_key_calculation = true;
    static constexpr bool has_cheap_key_holder = true;
    static constexpr bool has_pre_computed_hashes = false;

    static HashMethodContextPtr createContext(const HashMethodContextSettings &) { return nullptr; }

    const IColumn * indexes = nullptr;
    const char * positions = nullptr;
    size_t size_of_index_type = 0;
    size_t dictionary_size = 0;


    HashMethodSingleLowCardinalityDictionaryIndex(
        const ColumnRawPtrs & key_columns_low_cardinality,
        const Sizes &,
        const HashMethodContextPtr &,
        RowRange /*rows*/ = {})
        : Base()
    {
        const auto * low_cardinality_column
            = typeid_cast<const ColumnLowCardinality *>(key_columns_low_cardinality[0]);
        if (!low_cardinality_column)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Invalid aggregation key type for HashMethodSingleLowCardinalityDictionaryIndex. "
                "Expected LowCardinality, got {}",
                key_columns_low_cardinality[0]->getName());

        indexes = low_cardinality_column->getIndexesPtr().get();
        positions = indexes->getRawData().data();
        size_of_index_type = low_cardinality_column->getSizeOfIndexType();
        dictionary_size = low_cardinality_column->getDictionary().size();
    }

    template <typename Index>
    [[nodiscard]] ALWAYS_INLINE UInt64 getIndexAt(size_t row) const
    {
        return unalignedLoad<Index>(positions + row * sizeof(Index));
    }

    /// Calls `f(row)` for the first row of [row_begin, row_end) with each dictionary position that is not marked in
    /// `marks`, and marks the position. A caller which only registers the keys keeps the marks of the positions that
    /// are already in its table, so that it looks up the table only for new positions instead of for every row. This
    /// matters most for a two-level table, whose lookups are several times slower than those of a single-level one.
    /// Returns false, without calling `f`, when the dictionary is larger than the range, so that the marks never take
    /// more memory than the indexes of a range.
    template <typename Index, typename F>
    ALWAYS_INLINE bool forEachRowOfUnmarkedIndex(PaddedPODArray<UInt8> & marks, size_t row_begin, size_t row_end, F && f) const
    {
        if (dictionary_size > row_end - row_begin)
            return false;

        if (marks.size() < dictionary_size)
            marks.resize_fill(dictionary_size, 0);

        /// Copies in locals: the stores into the marks could alias the members otherwise.
        const char * const index_data = positions;
        UInt8 * const mark_data = marks.data();
        const size_t num_marks = dictionary_size;
        for (size_t row = row_begin; row < row_end; ++row)
        {
            const UInt64 index = unalignedLoad<Index>(index_data + row * sizeof(Index));
            if (index >= num_marks) [[unlikely]]
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Index {} of single-dictionary LowCardinality column is out of dictionary of size {}",
                    index,
                    num_marks);

            /// Mark after `f`, which can throw before the key is in the table.
            if (!mark_data[index]) [[unlikely]]
            {
                f(row);
                mark_data[index] = 1;
            }
        }
        return true;
    }

    ALWAYS_INLINE UInt64 getKeyHolder(size_t row, Arena &) const
    {
        switch (size_of_index_type)
        {
            case sizeof(UInt8): return getIndexAt<UInt8>(row);
            case sizeof(UInt16): return getIndexAt<UInt16>(row);
            case sizeof(UInt32): return getIndexAt<UInt32>(row);
            case sizeof(UInt64): return getIndexAt<UInt64>(row);
            default:
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Unexpected size of index type for single-dictionary LowCardinality column");
        }
    }

    template <typename Data>
    ALWAYS_INLINE typename Base::EmplaceResult emplaceKeyAtIndex(Data & data, UInt64 index)
    {
        return Base::template emplaceImpl<true>(index, data, 0);
    }

    template <typename Data>
    ALWAYS_INLINE typename Base::FindResult findKeyAtIndex(Data & data, UInt64 index)
    {
        return Base::findKeyImpl(index, data);
    }

    template <typename Data>
    [[nodiscard]] ALWAYS_INLINE size_t getHashAtIndex(const Data & data, UInt64 index) const
    {
        return data.hash(index);
    }

    /// The index width is fixed for the whole column. Dispatch it once per hashing state so
    /// the aggregation loops use a typed load instead of selecting the width for every row.
    template <typename Index>
    struct StateWithIndexType
    {
        static constexpr bool has_mapped = Base::has_mapped;
        static constexpr bool has_cheap_key_calculation = Self::has_cheap_key_calculation;
        static constexpr bool has_cheap_key_holder = Self::has_cheap_key_holder;
        static constexpr bool has_pre_computed_hashes = Self::has_pre_computed_hashes;
        static constexpr bool has_index_deduplication = true;

        Self & state;

        template <typename F>
        ALWAYS_INLINE bool forEachRowOfUnmarkedIndex(PaddedPODArray<UInt8> & marks, size_t row_begin, size_t row_end, F && f) const
        {
            return state.template forEachRowOfUnmarkedIndex<Index>(marks, row_begin, row_end, std::forward<F>(f));
        }

        ALWAYS_INLINE UInt64 getKeyHolder(size_t row, Arena &) const
        {
            return state.template getIndexAt<Index>(row);
        }

        template <typename Data>
        ALWAYS_INLINE typename Base::EmplaceResult emplaceKey(Data & data, size_t row, Arena & pool)
        {
            return state.emplaceKeyAtIndex(data, getKeyHolder(row, pool));
        }

        template <typename Data>
        ALWAYS_INLINE typename Base::FindResult findKey(Data & data, size_t row, Arena & pool)
        {
            return state.findKeyAtIndex(data, getKeyHolder(row, pool));
        }

        template <typename Data>
        ALWAYS_INLINE size_t getHash(const Data & data, size_t row, Arena & pool) const
        {
            return state.getHashAtIndex(data, getKeyHolder(row, pool));
        }

        ALWAYS_INLINE bool isNullAt(size_t row) { return state.isNullAt(row); }
        ALWAYS_INLINE void resetCache() { state.resetCache(); }
        [[nodiscard]] ALWAYS_INLINE bool hasOnlyOneValueSinceLastReset() const { return state.hasOnlyOneValueSinceLastReset(); }
        [[nodiscard]] ALWAYS_INLINE UInt64 getCacheMissesSinceLastReset() const { return state.getCacheMissesSinceLastReset(); }
    };

    template <typename Callback>
    decltype(auto) dispatchIndexType(Callback & callback)
    {
        switch (size_of_index_type)
        {
            case sizeof(UInt8):
            {
                StateWithIndexType<UInt8> typed_state{*this};
                return callback(typed_state);
            }
            case sizeof(UInt16):
            {
                StateWithIndexType<UInt16> typed_state{*this};
                return callback(typed_state);
            }
            case sizeof(UInt32):
            {
                StateWithIndexType<UInt32> typed_state{*this};
                return callback(typed_state);
            }
            case sizeof(UInt64):
            {
                StateWithIndexType<UInt64> typed_state{*this};
                return callback(typed_state);
            }
            default:
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "Unexpected size of index type for single-dictionary LowCardinality column");
        }
    }

    using Base::emplaceKey;
    using Base::findKey;
    using Base::getHash;
};

/// Dispatch single-dictionary index widths once per hashing state. Other hashing states pass
/// through unchanged, keeping the generic aggregation call sites shared by all methods.
template <typename State, typename Callback>
decltype(auto) dispatchLowCardinalityDictionaryIndex(State & state, Callback && callback)
{
    if constexpr (requires { state.dispatchIndexType(callback); })
        return state.dispatchIndexType(callback);
    else
        return callback(state);
}

class HashMethodSerializedContext : public HashMethodContext
{
public:
    explicit HashMethodSerializedContext(const HashMethodContextSettings & settings_)
        : settings(settings_)
    {}

    HashMethodContextSettings settings;
};

/** Hash by concatenating serialized key values.
  * The serialized value differs in that it uniquely allows to deserialize it, having only the position with which it starts.
  * That is, for example, for strings, it contains first the serialized length of the string, and then the bytes.
  * Therefore, when aggregating by several strings, there is no ambiguity.
  */
template <
    typename Value,
    typename Mapped,
    bool nullable,
    bool prealloc,
    bool for_sub_range = false>
struct HashMethodSerialized
    : public columns_hashing_impl::HashMethodBase<HashMethodSerialized<Value, Mapped, nullable, prealloc, for_sub_range>, Value, Mapped, false>
{
    using Self = HashMethodSerialized<Value, Mapped, nullable, prealloc, for_sub_range>;
    using Base = columns_hashing_impl::HashMethodBase<Self, Value, Mapped, false>;
    using EmplaceResult = typename Base::EmplaceResult;
    using FindResult = typename Base::FindResult;

    static HashMethodContextPtr createContext(const HashMethodContextSettings & settings)
    {
        return std::make_shared<HashMethodSerializedContext>(settings);
    }

    static constexpr bool has_cheap_key_calculation = false;
    /// `getKeyHolder` serializes every key column for the row. With `prealloc = false` that means a
    /// fresh `serializeKeysToPoolContiguous` into the arena; with `prealloc = true` and batch
    /// serialization disabled it means a per-row heap allocation plus the same serialization. This is
    /// the dominant cost of the aggregation, so `Aggregator` must not pay it twice per row to
    /// prefetch. When the keys *are* batch-serialized upfront this method prefetches on its own,
    /// using `precomputed_hashes` below, which needs no second `getKeyHolder` call.
    static constexpr bool has_cheap_key_holder = false;
    static constexpr bool has_pre_computed_hashes = prealloc;

    ColumnRawPtrs key_columns;
    size_t keys_size;
    std::vector<const UInt8 *> null_maps;

    /// Only used if prealloc is true.
    PaddedPODArray<UInt64> row_sizes;
    size_t total_size = 0;
    bool use_batch_serialize = false;
    /// With batch serialization, the keys of a block are serialized (and their hashes are computed) gradually, in chunks of
    /// consecutive rows that fit in the CPU cache, right before they are used. If all the keys of a big block are serialized
    /// and hashed in advance, every pass goes over several megabytes of temporary data per thread, and with many threads
    /// it does not fit in the cache. Every row is serialized once, and the keys stay valid until the end of the block.
    mutable PaddedPODArray<char> serialized_buffer;
    /// The serialized key of each row in `serialized_buffer`, filled for the serialized rows.
    mutable PaddedPODArray<std::string_view> serialized_keys;
    /// The keys of the rows below this one are serialized.
    mutable size_t serialized_rows = 0;
    mutable size_t serialized_bytes = 0;
    size_t max_bytes_in_chunk = 0;
    /// The positions to serialize the rows of the current chunk into.
    mutable PODArray<char *> memories;

    /// Dense cache of aggregate state pointers keyed by the linearized positions of the
    /// `LowCardinality` dictionaries. It is enabled when every key is a non-nullable
    /// `LowCardinality` column and the product of the dictionary sizes is small, so that a repeated
    /// key tuple skips serializing and hashing the key entirely. The hash table still stores the
    /// serialized key values, so the output, merge and spill paths are not affected.
    static constexpr size_t lc_cache_max_size = 1 << 16;
    using LcCacheValue = std::conditional_t<std::is_void_v<Mapped>, char *, Mapped>;
    bool lc_cache_enabled = false;
    std::vector<size_t> lc_strides;
    ColumnRawPtrs lc_index_columns;
    std::vector<LcCacheValue> lc_cache;
    /// A sub-range state with more positions than slots hashes the position to a slot that remembers it.
    struct LcHashedSlot
    {
        size_t position = 0;
        LcCacheValue value = nullptr;
    };
    std::vector<LcHashedSlot> lc_hashed_cache;
    size_t lc_hashed_shift = 0;
    /// The rows a sub-range state's cache is valid for: the keys constant over them are not part of the position.
    size_t lc_range_begin = 0;
    size_t lc_range_end = 0;
    /// Scratch for the non-batch `getKeyHolder`: the serialized key bytes must
    /// outlive `emplaceKey`, because the pre-emplace key snapshot returned in
    /// `EmplaceResult` is consumed after it returns (the top-K heap persists it).
    mutable PaddedPODArray<char> serialize_scratch;

    /// Per-row canonical hashes of the serialized keys computed using the hash table's hash function.
    /// Filled lazily, chunk by chunk, starting from the first emplace/find call (because we need access to `Data::hash`).
    /// Only used when `can_precompute_hashes` is true.
    PaddedPODArray<size_t> precomputed_hashes;
    /// The hashes of the rows below this one are computed.
    size_t hashed_rows = 0;
    /// `precomputed_hashes_initialized` starts `true` by default so the hot path skips the lazy-init
    /// gate when precomputation is statically disabled. It is set to `false` in the constructor only
    /// when we actually plan to precompute hashes (and is flipped back to `true` after the first call).
    bool precomputed_hashes_initialized = true;
    bool can_precompute_hashes = false;

    /// Skip the precomputed-hash prefetch path when the hash table's buffer is below a quarter of this size,
    /// the `min_bytes_for_prefetch` threshold used by `Aggregator::executeImpl`.
    /// Holds the raw setting; `minBytesForPrefetch` adjusts it for the cell size on the first
    /// emplace/find call, once `Data` is known. Checked there as well.
    size_t min_bytes_for_prefetch = 0;

    std::unique_ptr<PrefetchingHelper> prefetching;
    size_t prefetch_look_ahead = PrefetchingHelper::getInitialLookAheadValue();
    /// Absolute row index at which `calcPrefetchLookAhead` should fire. Computed lazily as
    /// `first_row + PrefetchingHelper::iterationsToMeasure()` so that calibration is
    /// interval-relative — matches the pattern used in `Aggregator::executeImplBatch` and
    /// remains correct when `emplaceKey`/`findKey` are called over sliced ranges
    /// (e.g. `executeOnBlockSmall` with non-zero `row_begin`).
    size_t calibration_row = PrefetchingHelper::iterationsToMeasure();

    HashMethodSerialized(const ColumnRawPtrs & key_columns_, const Sizes & /*key_sizes*/, const HashMethodContextPtr & context, RowRange row_range = {})
        : key_columns(key_columns_), keys_size(key_columns_.size())
    {
        const auto * hash_serialized_context = typeid_cast<const HashMethodSerializedContext *>(context.get());
        if (!hash_serialized_context)
        {
            const auto & cached_val = *context;
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid type for HashMethodSerialized context: {}",
                            demangle(typeid(cached_val).name()));
        }

        if constexpr (nullable)
        {
            null_maps.resize(keys_size, nullptr);
            for (size_t i = 0; i < keys_size; ++i)
            {
                if (const auto * nullable_column = typeid_cast<const ColumnNullable *>(key_columns[i]))
                {
                    /// A NULL flag must be serialized for the columns without a null map as well,
                    /// so that the keys from the columns with and without a null map are equal.
                    null_maps[i] = nullable_column->getNullMapRawDataOrZeros();
                    key_columns[i] = nullable_column->getNestedColumnPtr().get();
                }
            }
        }

        if constexpr (!nullable && Base::has_mapped)
        {
            if (!hash_serialized_context->settings.simple_count)
                initLowCardinalityCache(row_range);
        }

        if constexpr (prealloc)
        {
            null_maps.resize(keys_size, nullptr);

            /// Calculate serialized value size for each key column in each row.
            for (size_t i = 0; i < keys_size; ++i)
                key_columns[i]->collectSerializedValueSizes(row_sizes, null_maps[i], /*settings=*/nullptr);

            for (auto row_size : row_sizes)
                total_size += row_size;

            use_batch_serialize = shouldUseBatchSerialize();
            if (use_batch_serialize)
            {
                serialized_buffer.resize(total_size);
                serialized_keys.resize(row_sizes.size());
                max_bytes_in_chunk = maxBytesInKeyChunk();
            }
        }

        /// We can only precompute canonical per-row hashes when:
        ///   1. We have the serialized keys upfront (batch serialization is in use), and
        ///   2. We use the hash table's actual hash function (deferred to first emplace/find), and
        ///   3. Software prefetch is enabled by the caller (mirrors `enable_software_prefetch_in_aggregation`).
        /// Without batch serialization, fall back to the regular `data.prefetch(key_holder)` path.
        /// The hash-table size threshold (`min_bytes_for_prefetch`) is enforced lazily on the first
        /// emplace/find call, once `Data` is known.
        if constexpr (has_pre_computed_hashes)
        {
            if (use_batch_serialize && hash_serialized_context->settings.enable_prefetch)
            {
                can_precompute_hashes = true;
                precomputed_hashes_initialized = false;
                min_bytes_for_prefetch = hash_serialized_context->settings.min_bytes_for_prefetch;
                prefetching = std::make_unique<PrefetchingHelper>();
            }
        }
    }

    /// Set up the `LowCardinality` position cache when every key column is a non-nullable `LowCardinality`: a dense array
    /// when the product of the dictionary sizes is small enough, otherwise (sub-range states only) a hashed one.
    void initLowCardinalityCache(RowRange row_range)
    {
        if (keys_size < 2)
            return;

        size_t range_begin = 0;
        size_t range_end = 0;
        if constexpr (for_sub_range)
        {
            range_end = std::min(row_range.end, key_columns[0]->size());
            range_begin = std::min(row_range.begin, range_end);
            /// A slot is filled at the second row of a key new to the table, so it first hits at the third.
            if (range_end - range_begin < 3)
                return;
        }

        std::vector<size_t> dict_sizes;
        dict_sizes.reserve(keys_size);
        size_t product = 1;
        constexpr size_t max_product = for_sub_range ? std::numeric_limits<size_t>::max() : lc_cache_max_size;

        for (size_t i = 0; i < keys_size; ++i)
        {
            const auto * low_cardinality = typeid_cast<const ColumnLowCardinality *>(key_columns[i]);
            if (!low_cardinality || low_cardinality->getDictionary().nestedColumnIsNullable())
                return;

            const size_t dict_size = low_cardinality->getDictionary().size();

            if constexpr (for_sub_range)
            {
                if (isConstantOnRange(low_cardinality->getIndexes(), range_begin, range_end))
                    continue;
            }

            if (dict_size == 0 || product > max_product / dict_size)
                return;

            product *= dict_size;
            dict_sizes.push_back(dict_size);
            lc_index_columns.push_back(low_cardinality->getIndexesPtr().get());
        }

        const size_t num_cached_keys = dict_sizes.size();
        lc_strides.assign(num_cached_keys, 1);
        for (size_t i = num_cached_keys; i > 1; --i)
            lc_strides[i - 2] = lc_strides[i - 1] * dict_sizes[i - 1];

        lc_cache_enabled = true;
        if constexpr (for_sub_range)
        {
            lc_range_begin = range_begin;
            lc_range_end = range_end;
            /// At most twice the rows of the range, however large the dictionaries are.
            const size_t slots = std::min(std::bit_ceil(2 * (range_end - range_begin)), lc_cache_max_size);
            if (product > slots)
            {
                lc_hashed_cache.assign(slots, {});
                lc_hashed_shift = 64 - std::countr_zero(slots);
                return;
            }
        }
        lc_cache.assign(product, nullptr);
    }

    static bool isConstantOnRange(const IColumn & column, size_t begin, size_t end)
    {
        if (end - begin < 2)
            return true;
        const size_t width = column.sizeOfValueIfFixed();
        const char * data = column.getRawData().data() + begin * width;
        return memcmp(data, data + width, (end - begin - 1) * width) == 0;
    }

    ALWAYS_INLINE size_t getLowCardinalityPosition(size_t row) const
    {
        size_t position = 0;
        for (size_t i = 0; i < lc_index_columns.size(); ++i)
            position += lc_index_columns[i]->getUInt(row) * lc_strides[i];
        return position;
    }

    ALWAYS_INLINE LcCacheValue & getLowCardinalityCacheSlot(size_t row)
    {
        const size_t position = getLowCardinalityPosition(row);
        if constexpr (for_sub_range)
        {
            chassert(row >= lc_range_begin && row < lc_range_end);
            if (lc_hashed_shift)
            {
                LcHashedSlot & slot = lc_hashed_cache[common::mulIgnoreOverflow(position, 0x9E3779B97F4A7C15ULL) >> lc_hashed_shift];
                if (slot.position != position)
                {
                    slot.position = position;
                    slot.value = nullptr;
                }
                return slot.value;
            }
        }
        return lc_cache[position];
    }

    template <typename Data>
    ALWAYS_INLINE EmplaceResult emplaceKey(Data & data, size_t row, Arena & pool)
    {
        if constexpr (Base::has_mapped)
        {
            if (lc_cache_enabled)
            {
                LcCacheValue & cached = getLowCardinalityCacheSlot(row);
                if (cached != nullptr)
                    return EmplaceResult(cached, cached, false);

                auto result = Base::emplaceKey(data, row, pool);
                if (!result.isInserted())
                    cached = result.getMapped();
                return result;
            }
        }
        return Base::emplaceKey(data, row, pool);
    }

    template <typename Data>
    ALWAYS_INLINE FindResult findKey(Data & data, size_t row, Arena & pool)
    {
        if constexpr (Base::has_mapped)
        {
            if (lc_cache_enabled)
            {
                LcCacheValue & cached = getLowCardinalityCacheSlot(row);
                if (cached != nullptr)
                    return FindResult(&cached, true, 0);
            }
        }
        return Base::findKey(data, row, pool);
    }

    /// Prepares the computation of per-row canonical hashes of the serialized keys using `Data::hash`.
    /// Called once on the first `emplaceKey`/`findKey`, when `Data` becomes known.
    /// Also applies the `min_bytes_for_prefetch` size-threshold contract: skip the precomputed-hash
    /// + prefetch path when the hash table is small enough to fit in caches. Uses a quarter of the threshold of
    /// `Aggregator::executeImpl`'s `prefetch` gate, cell-size correction included.
    template <typename Data>
    NO_INLINE void initPrecomputedHashes(const Data & data, size_t first_row)
        requires prealloc
    {
        precomputed_hashes_initialized = true;
        calibration_row = first_row + PrefetchingHelper::iterationsToMeasure();

        /// This method prefetches on its own instead of going through `Aggregator`'s gate, so it has
        /// to apply the same cell-size correction the gate does - see `minBytesForPrefetch`. Without
        /// it a key-only table (`GROUP BY` without aggregate functions) would wait for the byte
        /// threshold of a table twice as wide, and so start prefetching at twice the cardinality.
        /// A quarter of it: unlike `Aggregator`'s look-ahead, this prefetch reuses the hash of the lookup, so it pays off sooner.
        const size_t min_bytes = minBytesForPrefetch<Data, Base::has_mapped>(min_bytes_for_prefetch) / 4;
        if (min_bytes_for_prefetch != 0 && bytesForPrefetch(data) <= min_bytes)
        {
            can_precompute_hashes = false;
            return;
        }

        /// The hashes are computed together with the serialization of the keys, see `getPrecomputedHash`.
        precomputed_hashes.resize(row_sizes.size());
        /// The keys of the rows below the first one may be not serialized, see `skipRowsBefore`.
        hashed_rows = std::max(hashed_rows, first_row);
    }

    /// The top-K filter of `Aggregator` skips rows without a lookup, but the precomputed hashes would hash and prefetch them.
    void disablePrecomputedHashes()
        requires prealloc
    {
        can_precompute_hashes = false;
        precomputed_hashes_initialized = true;
    }

    /// The rows below this one are not requested anymore, so they are not serialized and hashed.
    /// Called when the rows of the block are processed starting from the middle of it, so that the first chunk
    /// does not start from row 0 (e.g. the remainder of a block after an adaptive aggregation split).
    void skipRowsBefore(size_t row)
    {
        serialized_rows = std::max(serialized_rows, row);
        hashed_rows = std::max(hashed_rows, row);
    }

    /// Serializes the next chunk of keys, which ends after the row.
    void serializeNextChunk(size_t row) const
        requires prealloc
    {
        /// Besides the serialized key, each row takes its `std::string_view`, its hash and a pointer in `memories`.
        static constexpr size_t bytes_per_row = sizeof(std::string_view) + sizeof(size_t) + sizeof(char *);
        const size_t begin = serialized_rows;
        const size_t rows = row_sizes.size();

        /// The chunk is assembled in a single pass over the rows: it is on the hot path of aggregation.
        memories.resize(rows - begin);
        const UInt64 * sizes = row_sizes.data();
        std::string_view * keys = serialized_keys.data();
        char ** chunk_memories = memories.data();
        char * memory = serialized_buffer.data() + serialized_bytes;
        size_t chunk_bytes = 0;
        size_t end = begin;
        for (; end < rows; ++end)
        {
            const size_t size = sizes[end];
            chunk_bytes += size + bytes_per_row;
            if (end > row && chunk_bytes > max_bytes_in_chunk)
                break;
            keys[end] = std::string_view(memory, size);
            chunk_memories[end - begin] = memory;
            memory += size;
        }
        serialized_bytes = memory - serialized_buffer.data();
        memories.resize(end - begin);

        for (size_t i = 0; i < keys_size; ++i)
        {
            if constexpr (nullable)
                key_columns[i]->batchSerializeValueIntoMemoryWithNull(memories, begin, null_maps[i], /*settings=*/nullptr);
            else
                key_columns[i]->batchSerializeValueIntoMemory(memories, begin, /*settings=*/nullptr);
        }

        serialized_rows = end;
    }

    ALWAYS_INLINE std::string_view getSerializedKey(size_t row) const
        requires prealloc
    {
        if (row >= serialized_rows) [[unlikely]]
            serializeNextChunk(row);
        return serialized_keys[row];
    }

    /// The hash of the serialized key of the row with the hash function of the hash table.
    template <typename Data>
    ALWAYS_INLINE size_t getPrecomputedHash(const Data & data, size_t row)
        requires prealloc
    {
        if (row >= hashed_rows) [[unlikely]]
        {
            if (row >= serialized_rows)
                serializeNextChunk(row);
            for (; hashed_rows < serialized_rows; ++hashed_rows)
                precomputed_hashes[hashed_rows] = data.hash(getSerializedKey(hashed_rows));
        }
        return precomputed_hashes[row];
    }

    /// Prefetch the cell of the hash table for a row ahead.
    template <typename Data>
    ALWAYS_INLINE void prefetchByPrecomputedHash(Data & data, size_t row)
        requires prealloc
    {
        if (row < row_sizes.size())
            data.prefetchByHash(getPrecomputedHash(data, row));
    }

    bool shouldUseBatchSerialize() const
    {
#if defined(__aarch64__)
        // On ARM64 architectures, always use batch serialization, otherwise it would cause performance degradation in related perf tests.
        return true;
#endif

        size_t l2_size = getL2CacheSize();
        // Calculate the average row size.
        size_t avg_row_size = total_size / std::max(row_sizes.size(), 1uz);
        // Use batch serialization only if total size fits in 4x L2 cache and average row size is small.
        return total_size <= 4 * l2_size && avg_row_size < 128;
    }

    friend class columns_hashing_impl::HashMethodBase<Self, Value, Mapped, false>;

    /// Batch serialization retains every key for the block. The other paths reuse scratch or roll back
    /// the key's arena allocation on discard, so their views cannot be retained between rows.
    bool keyViewsAreBlockStable() const { return use_batch_serialize; }

    ALWAYS_INLINE ArenaKeyHolder getKeyHolder(size_t row, Arena & pool) const
    requires prealloc
    {
        if (use_batch_serialize)
            return ArenaKeyHolder{getSerializedKey(row), pool};
        else
        {
            serialize_scratch.resize(row_sizes[row]);
            char * memory = serialize_scratch.data();
            std::string_view key(memory, row_sizes[row]);
            for (size_t j = 0; j < keys_size; ++j)
            {
                if constexpr (nullable)
                    memory = key_columns[j]->serializeValueIntoMemoryWithNull(row, memory, null_maps[j], /*settings=*/nullptr);
                else
                    memory = key_columns[j]->serializeValueIntoMemory(row, memory, /*settings=*/nullptr);
            }

            return ArenaKeyHolder{key, pool};
        }
    }

    ALWAYS_INLINE SerializedKeyHolder getKeyHolder(size_t row, Arena & pool) const
    requires(!prealloc)
    {
        if constexpr (nullable)
        {
            const char * begin = nullptr;

            size_t sum_size = 0;
            for (size_t j = 0; j < keys_size; ++j)
                sum_size += key_columns[j]->serializeValueIntoArenaWithNull(row, pool, begin, null_maps[j], /*settings=*/nullptr).size();

            return SerializedKeyHolder{{begin, sum_size}, pool};
        }

        return SerializedKeyHolder{
            serializeKeysToPoolContiguous(row, keys_size, key_columns, pool),
            pool};
    }
};

/// Only a state that can build the position cache has a sub-range variant; the per-run in-order path never builds a
/// `prealloc` state (`Aggregator::method_chosen_for_in_order`).
template <typename Value, typename Mapped>
requires (!std::is_void_v<Mapped>)
struct SubRangeStateOf<HashMethodSerialized<Value, Mapped, false, false, false>>
{
    using Type = HashMethodSerialized<Value, Mapped, false, false, true>;
};

}

/// Explicit instantiation of LowCardinalityDictionaryCache::cache which is a really heavy template
extern template class CacheBase<
    ColumnsHashing::LowCardinalityDictionaryCache::DictionaryKey,
    ColumnsHashing::LowCardinalityDictionaryCache::CachedValues,
    ColumnsHashing::LowCardinalityDictionaryCache::DictionaryKeyHash>;
}
