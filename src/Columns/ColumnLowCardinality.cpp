#include <Columns/ColumnLowCardinality.h>

#include <utility>

#include <Columns/ColumnString.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/IDataType.h>
#include <DataTypes/NumberTraits.h>
#include <Common/Exception.h>
#include <Common/HashTable/HashSet.h>
#include <Common/HashTable/HashMap.h>
#include <Common/assert_cast.h>
#include <base/types.h>
#include <base/sort.h>
#include <base/scope_guard.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
    extern const int PARAMETER_OUT_OF_BOUND;
}

void throwUnexpectedLowCardinalityIndexType(size_t size)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of index type for low cardinality column: {}", size);
}

namespace
{
    /// The range path starts to win around 64 rows when there are only a few distinct short keys.
    constexpr size_t max_rows_to_translate_individually = 64;

    void checkColumn(const IColumn & column)
    {
        if (!dynamic_cast<const IColumnUnique *>(&column))
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "ColumnUnique expected as an argument of ColumnLowCardinality.");
    }

    template <typename T>
    PaddedPODArray<T> * getIndexesData(IColumn & indexes)
    {
        auto * column = typeid_cast<ColumnVector<T> *>(&indexes);
        if (column)
            return &column->getData();

        return nullptr;
    }

    template <typename T>
    MutableColumnPtr mapUniqueIndexImplRef(PaddedPODArray<T> & index)
    {
        PaddedPODArray<T> copy(index.cbegin(), index.cend());

        HashMap<T, T> hash_map;
        for (auto val : index)
            hash_map.insert({val, static_cast<T>(hash_map.size())});

        auto res_col = ColumnVector<T>::create();
        auto & data = res_col->getData();

        data.resize(hash_map.size());
        for (const auto & val : hash_map)
            data[val.getMapped()] = val.getKey();

        for (auto & ind : index)
            ind = hash_map[ind];

        for (size_t i = 0; i < index.size(); ++i)
            if (data[index[i]] != copy[i])
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected {}, but got {}", toString(data[index[i]]), toString(copy[i]));

        return res_col;
    }

    template <typename T>
    MutableColumnPtr mapUniqueIndexImpl(PaddedPODArray<T> & index)
    {
        if (index.empty())
            return ColumnVector<T>::create();

        auto size = index.size();

        T max_val = index[0];
        for (size_t i = 1; i < size; ++i)
            max_val = std::max(max_val, index[i]);

        /// May happen when dictionary is shared.
        if (max_val > size)
            return mapUniqueIndexImplRef(index);

        auto map_size = static_cast<UInt64>(max_val) + 1;
        PaddedPODArray<T> map(map_size, 0);
        T zero_pos_value = index[0];
        index[0] = 0;
        T cur_pos = 0;
        for (size_t i = 1; i < size; ++i)
        {
            T val = index[i];
            if (val != zero_pos_value && map[val] == 0)
            {
                ++cur_pos;
                map[val] = cur_pos;
            }

            index[i] = map[val];
        }

        auto res_col = ColumnVector<T>::create(static_cast<UInt64>(cur_pos) + 1);
        auto & data = res_col->getData();
        data[0] = zero_pos_value;
        for (size_t i = 0; i < map_size; ++i)
        {
            auto val = map[i];
            if (val)
                data[val] = static_cast<T>(i);
        }

        return res_col;
    }

    /// Returns unique values of column. Write new index to column.
    MutableColumnPtr mapUniqueIndex(IColumn & column)
    {
        if (auto * data_uint8 = getIndexesData<UInt8>(column))
            return mapUniqueIndexImpl(*data_uint8);
        if (auto * data_uint16 = getIndexesData<UInt16>(column))
            return mapUniqueIndexImpl(*data_uint16);
        if (auto * data_uint32 = getIndexesData<UInt32>(column))
            return mapUniqueIndexImpl(*data_uint32);
        if (auto * data_uint64 = getIndexesData<UInt64>(column))
            return mapUniqueIndexImpl(*data_uint64);
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Indexes column for getUniqueIndex must be ColumnUInt, got {}", column.getName());
    }

    /// Returns the positions used by `indexes[begin, end)` in the order of their first occurrence, the same list as `mapUniqueIndex`.
    template <typename T>
    MutableColumnPtr getUsedPositions(
        PaddedSpan<const T> indexes, size_t begin, size_t end, size_t dictionary_size, size_t num_special_positions)
    {
        auto res = ColumnVector<T>::create(dictionary_size);
        T * positions = res->getData().data();
        size_t num_positions = 0;

        PaddedPODArray<UInt8> seen(dictionary_size, 0);
        UInt8 * seen_data = seen.data();
        const T * data = indexes.data();

        size_t row = begin;
        if (dictionary_size > num_special_positions)
        {
            size_t regular_left = dictionary_size - num_special_positions;
            /// A block that repeats the previous row (e.g. a sorted column) is skipped with vector compares.
            constexpr size_t block_size = 32 / sizeof(T);
            while (row < end)
            {
                size_t found_regular = 0;
                if (end - row >= block_size)
                {
                    if (row != begin)
                    {
                        bool all_same = true;
                        for (size_t i = 0; i < block_size; ++i)
                            all_same &= data[row + i] == data[row + i - 1];
                        if (all_same)
                        {
                            row += block_size;
                            continue;
                        }
                    }

                    /// A constant trip count lets the block be unrolled.
#pragma clang loop unroll(full)
                    for (size_t i = 0; i < block_size; ++i)
                    {
                        const T position = data[row + i];
                        if (!seen_data[position]) [[unlikely]]
                        {
                            seen_data[position] = 1;
                            positions[num_positions] = position;
                            ++num_positions;
                            found_regular += position >= num_special_positions;
                        }
                    }
                    row += block_size;
                }
                else
                {
                    for (; row < end; ++row)
                    {
                        const T position = data[row];
                        if (!seen_data[position])
                        {
                            seen_data[position] = 1;
                            positions[num_positions] = position;
                            ++num_positions;
                            found_regular += position >= num_special_positions;
                        }
                    }
                }
                if (found_regular >= regular_left)
                    break;
                regular_left -= found_regular;
            }
        }

        /// Only the special positions (the default and NULL) can occur first in the rest of the rows.
        std::array<std::pair<size_t, T>, 2> found;
        size_t num_found = 0;
        for (size_t special = 0; special < num_special_positions; ++special)
        {
            if (seen_data[special])
                continue;
            const T * it = std::find(data + row, data + end, static_cast<T>(special));
            if (it != data + end)
            {
                found[num_found] = {static_cast<size_t>(it - data), static_cast<T>(special)};
                ++num_found;
            }
        }
        if (num_found == 2 && found[1].first < found[0].first)
            std::swap(found[0], found[1]);
        for (size_t i = 0; i < num_found; ++i)
        {
            positions[num_positions] = found[i].second;
            ++num_positions;
        }

        res->getData().resize(num_positions);
        return res;
    }
}


ColumnLowCardinality::ColumnLowCardinality(
    MutableColumnPtr && column_unique_,
    MutableColumnPtr && indexes_,
    bool is_shared,
    bool has_single_dictionary_for_part_)
    : dictionary(std::move(column_unique_), is_shared)
    , idx(std::move(indexes_))
    , has_single_dictionary_for_part(has_single_dictionary_for_part_)
{
}

void ColumnLowCardinality::tryAdoptSharedDictionary(const ColumnLowCardinality & source)
{
    /// Read the dictionary through the const overload: it may be shared, and the non-const `WrappedPtr`
    /// accessor would go through `assumeMutableRef` and trip `chassert(use_count() == 1)`.
    const auto & current_dictionary = std::as_const(*this).getDictionary();
    const auto & source_dictionary = source.getDictionary();
    if (!source.isSharedDictionary() || (isSharedDictionary() && &current_dictionary == &source_dictionary))
        return;

    /// Adopt only into an empty column. A column holding only defaults could also take the source dictionary
    /// without renumbering its indexes, but then it would retain the source values of rows that were not
    /// copied: in `JoinCommon::filterWithBlanks`, the blanks for unmatched rows precede the matched range,
    /// and functions evaluated over the dictionary of the right key would see the unmatched left keys.
    if (!empty())
        return;

    /// A private source can still be mutated in place. A shared source must also be structurally compatible,
    /// otherwise insertions need to rebuild the dictionary for conversions such as nullable promotion.
    if (current_dictionary.nestedColumnIsNullable() != source_dictionary.nestedColumnIsNullable()
        || !current_dictionary.structureEquals(source_dictionary))
        return;

    dictionary.setShared(source.getDictionaryPtr());
    has_single_dictionary_for_part = source.hasSingleDictionaryForPart();
}

void ColumnLowCardinality::insert(const Field & x)
{
    compactIfSharedDictionary();
    idx.insertIndex(getDictionary().uniqueInsert(x));
}

bool ColumnLowCardinality::tryInsert(const Field & x)
{
    compactIfSharedDictionary();

    size_t index = 0;
    if (!dictionary.getColumnUnique().tryUniqueInsert(x, index))
        return false;

    idx.insertIndex(index);
    return true;
}

void ColumnLowCardinality::insertDefault()
{
    idx.insertIndex(std::as_const(*this).getDictionary().getDefaultValueIndex());
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnLowCardinality::insertFrom(const IColumn & src, size_t n)
#else
void ColumnLowCardinality::doInsertFrom(const IColumn & src, size_t n)
#endif
{
    const auto * low_cardinality_src = typeid_cast<const ColumnLowCardinality *>(&src);

    if (!low_cardinality_src)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Expected ColumnLowCardinality, got {}", src.getName());

    size_t position = low_cardinality_src->getIndexes().getUInt(n);
    const bool was_empty = empty();

    /// Unlike `insertRangeFrom`, a single-row copy does not adopt the source dictionary: it is called in hot
    /// loops (sorting, merging), where the adoption checks are measurable, and a column assembled from single
    /// rows (in-order aggregation keys, expired rows of `TTL GROUP BY`) would otherwise retain the whole source
    /// dictionary, so functions evaluated over the dictionary would see values of the rows that were not copied.

    /// Compare addresses through the const overload: the dictionary may be shared with `src`, and the
    /// non-const `WrappedPtr` accessor would go through `assumeMutableRef` and trip `chassert(use_count() == 1)`.
    if (&low_cardinality_src->getDictionary() == &std::as_const(*this).getDictionary())
    {
        /// Dictionary is shared with src column. Insert only index.
        /// A verified source can initialize an empty column or extend a verified column (including after adoption
        /// by `insertRangeFrom`) without changing the meaning of its dictionary indexes.
        has_single_dictionary_for_part
            = low_cardinality_src->hasSingleDictionaryForPart() && (was_empty || hasSingleDictionaryForPart());
        idx.insertIndex(position);
    }
    else
    {
        compactIfSharedDictionary();
        const auto & nested = *low_cardinality_src->getDictionary().getNestedColumn();
        idx.insertIndex(getDictionary().uniqueInsertFrom(nested, position));
    }
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnLowCardinality::insertManyFrom(const IColumn & src, size_t position, size_t length)
#else
void ColumnLowCardinality::doInsertManyFrom(const IColumn & src, size_t position, size_t length)
#endif
{
    if (length == 0)
        return;

    const auto * low_cardinality_src = typeid_cast<const ColumnLowCardinality *>(&src);

    if (!low_cardinality_src)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Expected ColumnLowCardinality, got {}", src.getName());

    const size_t source_index = low_cardinality_src->getIndexes().getUInt(position);
    const bool was_empty = empty();

    /// Like a single-row copy, copies of one row do not adopt the source dictionary: the result (e.g. the
    /// selected row of `ConstantJoin` replicated with `insertManyFrom`) would otherwise retain all values
    /// of the source dictionary, and functions evaluated over the dictionary would see values of the rows
    /// that were not copied.

    /// Compare addresses through the const overload: the dictionary may be shared with `src`, and the
    /// non-const `WrappedPtr` accessor would go through `assumeMutableRef` and trip `chassert(use_count() == 1)`.
    if (&low_cardinality_src->getDictionary() == &std::as_const(*this).getDictionary())
    {
        /// Dictionary is shared with src column. Insert only indexes.
        /// A verified source can initialize an empty column or extend a verified column (including after adoption
        /// by `insertRangeFrom`) without changing the meaning of its dictionary indexes.
        has_single_dictionary_for_part
            = low_cardinality_src->hasSingleDictionaryForPart() && (was_empty || hasSingleDictionaryForPart());
        idx.insertManyIndexes(source_index, length);
    }
    else
    {
        compactIfSharedDictionary();
        const auto & nested = *low_cardinality_src->getDictionary().getNestedColumn();
        const size_t destination_index = getDictionary().uniqueInsertFrom(nested, source_index);
        idx.insertManyIndexes(destination_index, length);
    }
}

void ColumnLowCardinality::insertFromFullColumn(const IColumn & src, size_t n)
{
    compactIfSharedDictionary();
    idx.insertIndex(getDictionary().uniqueInsertFrom(src, n));
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnLowCardinality::insertRangeFrom(const IColumn & src, size_t start, size_t length)
#else
void ColumnLowCardinality::doInsertRangeFrom(const IColumn & src, size_t start, size_t length)
#endif
{
    const auto * low_cardinality_src = typeid_cast<const ColumnLowCardinality *>(&src);

    if (!low_cardinality_src)
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Expected ColumnLowCardinality, got {}", src.getName());

    if (length == 0)
        return;

    const bool was_empty = empty();

    tryAdoptSharedDictionary(*low_cardinality_src);

    /// Use the const overload on `*this` to compare dictionary addresses without going through
    /// the non-const `WrappedPtr::operator*` -> `assumeMutableRef` path, which would trip
    /// `chassert(use_count() == 1)` when the dictionary is shared (e.g. with a global dictionary).
    if (&low_cardinality_src->getDictionary() == &std::as_const(*this).getDictionary())
    {
        /// Dictionary is shared with src column. Insert only indexes.
        /// A verified source can initialize an empty column or extend a verified column (including after adoption)
        /// without changing the meaning of its dictionary indexes.
        has_single_dictionary_for_part
            = low_cardinality_src->hasSingleDictionaryForPart() && (was_empty || hasSingleDictionaryForPart());
        idx.insertIndexesRange(low_cardinality_src->getIndexes(), start, length);
    }
    else
    {
        compactIfSharedDictionary();

        if (length <= max_rows_to_translate_individually)
        {
            const IColumn & src_indexes = low_cardinality_src->getIndexes();
            if (start > src_indexes.size() || length > src_indexes.size() - start)
                throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND, "Parameters start = {}, length = {} are out of bound in "
                    "ColumnLowCardinality::insertRangeFrom method (size() = {}).", start, length, src_indexes.size());

            std::array<UInt64, max_rows_to_translate_individually> positions; // NOLINT(cppcoreguidelines-pro-type-member-init,hicpp-member-init) - only the first `length` entries are written before read
            for (size_t i = 0; i < length; ++i)
                positions[i] = src_indexes.getUInt(start + i);
            getDictionary().uniqueInsertRowsFrom(*low_cardinality_src->getDictionary().getNestedColumn(), {positions.data(), length});
            for (size_t i = 0; i < length; ++i)
                idx.insertIndex(positions[i]);
            return;
        }

        /// TODO: Support native insertion from other unique column. It will help to avoid null map creation.

        auto sub_idx = IColumn::mutate(low_cardinality_src->getIndexes().cut(start, length));
        auto idx_map = mapUniqueIndex(*sub_idx);

        auto src_nested = low_cardinality_src->getDictionary().getNestedColumn();
        auto used_keys = src_nested->index(*idx_map, 0);

        auto inserted_indexes = getDictionary().uniqueInsertRangeFrom(*used_keys, 0, used_keys->size());
        idx.insertIndexesRange(*inserted_indexes->index(*sub_idx, 0), 0, length);
    }
}

void ColumnLowCardinality::insertRangeFromFullColumn(const IColumn & src, size_t start, size_t length)
{
    compactIfSharedDictionary();
    auto inserted_indexes = getDictionary().uniqueInsertRangeFrom(src, start, length);
    idx.insertIndexesRange(*inserted_indexes, 0, length);
}

void ColumnLowCardinality::checkIndexesAreLimited(const IColumn & indexes, UInt64 limit)
{
    auto check_for_type = [&](auto type)
    {
        using ColumnType = decltype(type);
        const auto * column_ptr = typeid_cast<const ColumnVector<ColumnType> *>(&indexes);

        if (!column_ptr)
            return false;

        const auto & data = column_ptr->getData();
        size_t num_rows = data.size();
        if (num_rows == 0)
            return true;
        ColumnType max_position = 0;
        for (size_t i = 0; i < num_rows; ++i)
            max_position = std::max(max_position, data[i]);

        if (static_cast<UInt64>(max_position) >= limit)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                            "Index for LowCardinality is out of range. Dictionary size is {}, "
                            "but found index with value {}", limit, static_cast<UInt64>(max_position));

        return true;
    };

    if (!check_for_type(UInt8()) &&
        !check_for_type(UInt16()) &&
        !check_for_type(UInt32()) &&
        !check_for_type(UInt64()))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Invalid column for ColumnLowCardinality index. Expected UInt, got {}",
                        indexes.getName());
}

void ColumnLowCardinality::insertRangeFromDictionaryEncodedColumn(const IColumn & keys, const IColumn & indexes)
{
    checkIndexesAreLimited(indexes, keys.size());
    compactIfSharedDictionary();
    auto inserted_indexes = getDictionary().uniqueInsertRangeFrom(keys, 0, keys.size());
    idx.insertIndexesRange(*inserted_indexes->index(indexes, 0), 0, indexes.size());
}

void ColumnLowCardinality::insertData(const char * pos, size_t length)
{
    compactIfSharedDictionary();
    idx.insertIndex(getDictionary().uniqueInsertData(pos, length));
}

std::string_view ColumnLowCardinality::serializeValueIntoArena(
    size_t n, Arena & arena, char const *& begin, const IColumn::SerializationSettings * settings) const
{
    return getDictionary().serializeValueIntoArena(getIndexes().getUInt(n), arena, begin, settings);
}

char * ColumnLowCardinality::serializeValueIntoMemory(size_t n, char * memory, const IColumn::SerializationSettings * settings) const
{
    return getDictionary().serializeValueIntoMemory(getIndexes().getUInt(n), memory, settings);
}

void ColumnLowCardinality::serializeAsComparable(size_t n, String & out) const
{
    getDictionary().getNestedColumn()->serializeAsComparable(getIndexes().getUInt(n), out);
}

namespace
{

template <typename IndexType>
void batchSerializeLowCardinalityString(
    const ColumnString & strings,
    const ColumnVector<IndexType> & indexes,
    const IColumn::SerializationSettings * settings,
    std::span<char *> memories,
    size_t start_row)
{
    const auto & offsets = strings.getOffsets();
    const auto & chars = strings.getChars();
    const auto & data = indexes.getData();
    const bool zero_byte = settings && settings->serialize_string_with_zero_byte;

    for (size_t row = 0, size = memories.size(); row < size; ++row)
    {
        const size_t index = data[start_row + row];
        const size_t begin = offsets[static_cast<ssize_t>(index) - 1];
        const size_t value_size = offsets[index] - begin;
        const size_t stored_size = value_size + zero_byte;
        char * memory = memories[row];
        unalignedStoreLittleEndian<size_t>(memory, stored_size);
        memory += sizeof(stored_size);
        memcpy(memory, &chars[begin], value_size);
        if (zero_byte)
            memory[value_size] = 0;
        memories[row] = memory + stored_size;
    }
}

template <typename IndexType>
void collectLowCardinalityStringSizes(
    const ColumnString & strings,
    const ColumnVector<IndexType> & indexes,
    const IColumn::SerializationSettings * settings,
    PaddedPODArray<UInt64> & sizes)
{
    const auto & offsets = strings.getOffsets();
    const auto & data = indexes.getData();
    const bool zero_byte = settings && settings->serialize_string_with_zero_byte;

    for (size_t row = 0, size = sizes.size(); row < size; ++row)
    {
        const size_t index = data[row];
        const size_t value_size = offsets[index] - offsets[static_cast<ssize_t>(index) - 1];
        sizes[row] += sizeof(size_t) + value_size + zero_byte;
    }
}

template <typename IndexType>
void batchSerializeAsComparableLowCardinality(
    const IColumn & nested_dict,
    const ColumnVector<IndexType> & indexes,
    size_t num_rows,
    VectorWithMemoryTracking<String> & out,
    const IColumn::Permutation * permutation,
    const UInt8 * null_map)
{
    const auto & data = indexes.getData();
    batchSerializeAsComparableImpl(num_rows, out, permutation, null_map,
        [&](size_t src, String & dst) { nested_dict.serializeAsComparable(data[src], dst); });
}

}

void ColumnLowCardinality::batchSerializeValueIntoMemory(
    std::span<char *> memories, size_t start_row, const IColumn::SerializationSettings * settings) const
{
    chassert(start_row + memories.size() <= size());
    if (memories.empty())
        return;

    /// `LowCardinality(String)` is the common case; serialize its dictionary values directly
    /// instead of resolving every row through `IColumnUnique` and the nested column.
    if (!getDictionary().nestedColumnIsNullable())
    {
        if (const auto * strings = typeid_cast<const ColumnString *>(getDictionary().getNestedNotNullableColumn().get()))
        {
            const IColumn & indexes = getIndexes();
            switch (getSizeOfIndexType())
            {
                case sizeof(UInt8):
                    batchSerializeLowCardinalityString(*strings, assert_cast<const ColumnUInt8 &>(indexes), settings, memories, start_row);
                    return;
                case sizeof(UInt16):
                    batchSerializeLowCardinalityString(*strings, assert_cast<const ColumnUInt16 &>(indexes), settings, memories, start_row);
                    return;
                case sizeof(UInt32):
                    batchSerializeLowCardinalityString(*strings, assert_cast<const ColumnUInt32 &>(indexes), settings, memories, start_row);
                    return;
                case sizeof(UInt64):
                    batchSerializeLowCardinalityString(*strings, assert_cast<const ColumnUInt64 &>(indexes), settings, memories, start_row);
                    return;
                default:
                    break;
            }
        }
    }

    const IColumn & indexes = getIndexes();
    for (size_t i = 0; i < memories.size(); ++i)
        memories[i] = getDictionary().serializeValueIntoMemory(indexes.getUInt(start_row + i), memories[i], settings);
}

void ColumnLowCardinality::batchSerializeAsComparable(
    size_t num_rows, VectorWithMemoryTracking<String> & out,
    const Permutation * permutation, const UInt8 * null_map) const
{
    const IColumn & nested_dict = *getDictionary().getNestedColumn();
    const IColumn & indexes = getIndexes();
    switch (getSizeOfIndexType())
    {
        case sizeof(UInt8):
            batchSerializeAsComparableLowCardinality(nested_dict, assert_cast<const ColumnUInt8 &>(indexes), num_rows, out, permutation, null_map);
            return;
        case sizeof(UInt16):
            batchSerializeAsComparableLowCardinality(nested_dict, assert_cast<const ColumnUInt16 &>(indexes), num_rows, out, permutation, null_map);
            return;
        case sizeof(UInt32):
            batchSerializeAsComparableLowCardinality(nested_dict, assert_cast<const ColumnUInt32 &>(indexes), num_rows, out, permutation, null_map);
            return;
        case sizeof(UInt64):
            batchSerializeAsComparableLowCardinality(nested_dict, assert_cast<const ColumnUInt64 &>(indexes), num_rows, out, permutation, null_map);
            return;
        default:
            throwUnexpectedLowCardinalityIndexType(getSizeOfIndexType());
    }
}

std::optional<size_t> ColumnLowCardinality::getSerializedValueSize(size_t n, const IColumn::SerializationSettings * settings) const
{
    return getDictionary().getSerializedValueSize(getIndexes().getUInt(n), settings);
}

void ColumnLowCardinality::collectSerializedValueSizes(PaddedPODArray<UInt64> & sizes, const UInt8 * is_null, const IColumn::SerializationSettings * settings) const
{
    /// nullable is handled internally.
    chassert(is_null == nullptr);
    if (empty())
        return;

    size_t rows = size();
    if (sizes.empty())
        sizes.resize_fill(rows);
    else if (sizes.size() != rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Size of sizes: {} doesn't match rows_num: {}. It is a bug", sizes.size(), rows);

    /// Size only the dictionary entries referenced by rows, mirroring `batchSerializeValueIntoMemory`:
    /// a block may carry a dictionary much larger than itself (e.g. a per-part dictionary after a
    /// selective filter), and sizing the whole dictionary would then dominate the cost.
    if (!getDictionary().nestedColumnIsNullable())
    {
        if (const auto * strings = typeid_cast<const ColumnString *>(getDictionary().getNestedNotNullableColumn().get()))
        {
            const IColumn & indexes = getIndexes();
            switch (getSizeOfIndexType())
            {
                case sizeof(UInt8):
                    collectLowCardinalityStringSizes(*strings, assert_cast<const ColumnUInt8 &>(indexes), settings, sizes);
                    return;
                case sizeof(UInt16):
                    collectLowCardinalityStringSizes(*strings, assert_cast<const ColumnUInt16 &>(indexes), settings, sizes);
                    return;
                case sizeof(UInt32):
                    collectLowCardinalityStringSizes(*strings, assert_cast<const ColumnUInt32 &>(indexes), settings, sizes);
                    return;
                case sizeof(UInt64):
                    collectLowCardinalityStringSizes(*strings, assert_cast<const ColumnUInt64 &>(indexes), settings, sizes);
                    return;
                default:
                    break;
            }
        }
    }

    if (getDictionary().size() > rows)
    {
        const IColumn & indexes = getIndexes();
        for (size_t i = 0; i < rows; ++i)
        {
            const auto value_size = getDictionary().getSerializedValueSize(indexes.getUInt(i), settings);
            if (!value_size)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Serialized value size is unknown for the dictionary of {}", getName());
            sizes[i] += *value_size;
        }
        return;
    }

    PaddedPODArray<UInt64> dict_sizes;
    getDictionary().collectSerializedValueSizes(dict_sizes, nullptr, settings);
    idx.collectSerializedValueSizes(sizes, dict_sizes);
}

void ColumnLowCardinality::deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings * settings)
{
    compactIfSharedDictionary();
    idx.insertIndex(getDictionary().uniqueDeserializeAndInsertFromArena(in, settings));
}

void ColumnLowCardinality::computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const
{
    const auto & nested = getDictionary().getNestedColumn();
    const size_t dict_size = nested->size();

    PaddedPODArray<UInt32> dict_hash(dict_size);
    if (dict_size)
        nested->computeHashInto(0, dict_size, dict_hash.data(), true);

    idx.computeHashInto(dict_hash, row_begin, row_end, hash_out, initial);
}

void ColumnLowCardinality::updateHashFast(SipHash & hash) const
{
    idx.getIndexes()->updateHashFast(hash);
    getDictionary().getNestedColumn()->updateHashFast(hash);
}

MutableColumnPtr ColumnLowCardinality::cloneResized(size_t size) const
{
    /// Hold as `ColumnPtr` (immutable) to avoid triggering the `use_count == 1` assertion
    /// on the non-const `WrappedPtr::operator->` — the dictionary still shares the column with us.
    ColumnPtr unique_ptr = dictionary.getColumnUniquePtr();
    if (size == 0)
        unique_ptr = unique_ptr->cloneEmpty();

    return ColumnLowCardinality::create(
        IColumn::mutate(std::move(unique_ptr)),
        getIndexes().cloneResized(size),
        /*is_shared=*/false,
        size != 0 && hasSingleDictionaryForPart());
}

MutableColumnPtr ColumnLowCardinality::cloneNullable() const
{
    if (nestedIsNullable())
        return cloneFinalized();

    auto res = cloneFinalized();
    assert_cast<ColumnLowCardinality &>(*res).compactInplaceToNullable();
    return res;
}

int ColumnLowCardinality::compareAtImpl(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint, const Collator * collator) const
{
    const auto & low_cardinality_column = assert_cast<const ColumnLowCardinality &>(rhs);
    size_t n_index = getIndexAt(n);
    size_t m_index = low_cardinality_column.getIndexAt(m);
    if (collator)
        return getDictionary().getNestedColumn()->compareAtWithCollation(n_index, m_index, *low_cardinality_column.getDictionary().getNestedColumn(), nan_direction_hint, *collator);
    return getDictionary().compareAt(n_index, m_index, low_cardinality_column.getDictionary(), nan_direction_hint);
}

#if !defined(DEBUG_OR_SANITIZER_BUILD)
int ColumnLowCardinality::compareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const
#else
int ColumnLowCardinality::doCompareAt(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint) const
#endif
{
    return compareAtImpl(n, m, rhs, nan_direction_hint);
}

int ColumnLowCardinality::compareAtWithCollation(size_t n, size_t m, const IColumn & rhs, int nan_direction_hint, const Collator & collator) const
{
    return compareAtImpl(n, m, rhs, nan_direction_hint, &collator);
}

void ColumnLowCardinality::compareColumn(const IColumn & rhs, size_t rhs_row_num, PaddedPODArray<UInt64> * row_indexes,
    PaddedPODArray<Int8> & compare_results, int direction, int nan_direction_hint) const
{
    const IColumnUnique & dict = getDictionary();
    const size_t rows_to_compare = row_indexes ? row_indexes->size() : size();
    if (dict.size() > rows_to_compare)
    {
        IColumnHelper<ColumnLowCardinality>::compareColumn(rhs, rhs_row_num, row_indexes, compare_results, direction, nan_direction_hint);
        return;
    }

    const size_t num_rows = size();
    if (compare_results.empty())
        compare_results.resize(num_rows);
    else if (compare_results.size() != num_rows)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Size of compare_results: {} doesn't match rows_num: {}", compare_results.size(), num_rows);

    /// A row compares as its dictionary entry. The nested column of a nullable dictionary holds the NULL at its index.
    const auto & rhs_low_cardinality = assert_cast<const ColumnLowCardinality &>(rhs);
    PaddedPODArray<Int8> entry_results(dict.size());
    dict.getNestedColumn()->compareColumn(*rhs_low_cardinality.getDictionary().getNestedColumn(),
        rhs_low_cardinality.getIndexAt(rhs_row_num), nullptr, entry_results, direction, nan_direction_hint);

    auto fill = [&]<typename IndexType>()
    {
        const IndexType * indexes = assert_cast<const ColumnVector<IndexType> &>(getIndexes()).getData().data();
        Int8 * results = compare_results.data();
        if (!row_indexes)
        {
            for (size_t row = 0; row < num_rows; ++row)
                results[row] = entry_results[indexes[row]];
            return;
        }

        UInt64 * next = row_indexes->data();
        for (UInt64 row : *row_indexes)
        {
            const Int8 result = entry_results[indexes[row]];
            results[row] = result;
            *next = row;
            next += result == 0;
        }
        row_indexes->resize(next - row_indexes->data());
    };

    switch (getSizeOfIndexType())
    {
        case sizeof(UInt8): fill.template operator()<UInt8>(); break;
        case sizeof(UInt16): fill.template operator()<UInt16>(); break;
        case sizeof(UInt32): fill.template operator()<UInt32>(); break;
        case sizeof(UInt64): fill.template operator()<UInt64>(); break;
        default: throwUnexpectedLowCardinalityIndexType(getSizeOfIndexType());
    }
}

size_t ColumnLowCardinality::getEqualRangeEndAssumeSorted(size_t begin, size_t end, int nan_direction_hint) const
{
    /// The fast path searches over dictionary indexes rather than values: in a sorted column a run of equal
    /// values maps to a run of equal indexes, so equal indexes are contiguous. This holds only when distinct
    /// dictionary entries always have distinct values. Floating-point types break that invariant: -0.0 and
    /// +0.0, as well as the different NaN bit patterns, have distinct bit patterns yet compare equal. A
    /// dictionary built from deserialized data is not canonicalized (insert-time canonicalization unifies the
    /// NaNs of freshly inserted data, but does not apply when reading back, and -0.0 is not unified at all), so
    /// it can hold such value-equal entries separately. So for a floating-point inner type we compare values.
    if (WhichDataType(getDictionary().getNestedNotNullableColumn()->getDataType()).isFloat())
        return IColumn::getEqualRangeEndAssumeSorted(begin, end, nan_direction_hint);

    /// We only require equal values to be contiguous. If the column is sorted, then equal values are contiguous.
    /// If equal values are contiguous, then equal indexes are also contiguous.
    return getIndexes().getEqualRangeEndAssumeSorted(begin, end, nan_direction_hint);
}

bool ColumnLowCardinality::hasEqualValues() const
{
    if (getDictionary().size() <= 1)
        return true;
    return getIndexes().hasEqualValues();
}

void ColumnLowCardinality::getPermutationImpl(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                            size_t limit, int nan_direction_hint, Permutation & res, const Collator * collator) const
{
    if (limit == 0)
        limit = size();

    size_t unique_limit = getDictionary().size();
    Permutation unique_perm;
    if (collator)
        getDictionary().getNestedColumn()->getPermutationWithCollation(*collator, direction, stability, unique_limit, nan_direction_hint, unique_perm);
    else
        getDictionary().getNestedColumn()->getPermutation(direction, stability, unique_limit, nan_direction_hint, unique_perm);

    /// TODO: optimize with sse.

    /// Get indexes per row in column_unique.
    VectorWithMemoryTracking<VectorWithMemoryTracking<size_t>> indexes_per_row(getDictionary().size());
    size_t indexes_size = getIndexes().size();
    for (size_t row = 0; row < indexes_size; ++row)
        indexes_per_row[getIndexes().getUInt(row)].push_back(row);

    /// A float dictionary is not canonicalized, so -0.0 can sit next to +0.0, and one NaN payload next to
    /// another, while comparing equal. Rows of value-equal entries form one equal range, so a stable sort
    /// has to emit them in row order rather than one dictionary entry at a time.
    const IColumnUnique & dict = getDictionary();
    const bool merge_value_equal_entries = stability == IColumn::PermutationSortStability::Stable
        && WhichDataType(dict.getNestedNotNullableColumn()->getDataType()).isFloat();

    /// Replicate permutation.
    size_t perm_size = std::min(indexes_size, limit);
    res.resize(perm_size);
    size_t perm_index = 0;
    VectorWithMemoryTracking<size_t> merged_rows;
    for (size_t row = 0; row < unique_perm.size() && perm_index < perm_size;)
    {
        size_t next = row + 1;
        if (merge_value_equal_entries)
            while (next < unique_perm.size()
                && dict.compareAt(unique_perm[next - 1], unique_perm[next], dict, nan_direction_hint) == 0)
                ++next;

        const auto * row_indexes = &indexes_per_row[unique_perm[row]];
        if (next != row + 1)
        {
            merged_rows.clear();
            for (size_t i = row; i < next; ++i)
                merged_rows.insert(merged_rows.end(), indexes_per_row[unique_perm[i]].begin(), indexes_per_row[unique_perm[i]].end());
            ::sort(merged_rows.begin(), merged_rows.end());
            row_indexes = &merged_rows;
        }

        for (auto row_index : *row_indexes)
        {
            res[perm_index] = row_index;
            ++perm_index;

            if (perm_index == perm_size)
                break;
        }

        row = next;
    }
}

void ColumnLowCardinality::getPermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                        size_t limit, int nan_direction_hint, IColumn::Permutation & res) const
{
    getPermutationImpl(direction, stability, limit, nan_direction_hint, res);
}

namespace
{

/// Comparator for sorting LowCardinality column with the help of sorted dictionary.
/// NOTE: Dictionary itself must be sorted in ASC or DESC order depending on the requested direction.
template <typename IndexColumn, bool stable>
struct LowCardinalityComparator
{
    const IndexColumn & real_indexes;               /// Indexes column
    const PaddedPODArray<UInt64> & rank_by_index;   /// Maps original dictionary index to its rank in the sorted dictionary

    inline bool operator () (size_t lhs, size_t rhs) const
    {
        int ret = 0;

        const UInt64 lhs_index = real_indexes.getUInt(lhs);
        const UInt64 rhs_index = real_indexes.getUInt(rhs);

        if (lhs_index == rhs_index)
            ret = 0;
        else
            ret = CompareHelper<UInt64>::compare(rank_by_index[lhs_index], rank_by_index[rhs_index], 0);

        if (stable && ret == 0)
            return lhs < rhs;

        return ret < 0;
    }
};

}

template <typename IndexColumn>
void ColumnLowCardinality::updatePermutationWithIndexType(
    IColumn::PermutationSortStability stability, size_t limit, const PaddedPODArray<UInt64> & rank_by_index,
    bool has_value_equal_entries, IColumn::Permutation & res, EqualRanges & equal_ranges) const
{
    /// Cast indexes column to the real type so that compareAt and getUInt methods can be inlined.
    const IndexColumn * real_indexes = assert_cast<const IndexColumn *>(&getIndexes());

    /// Two rows share an equal range when their dictionary entries compare equal. Index identity decides
    /// that on its own unless value-equal entries were merged onto a shared rank.
    auto equal_by_index = [real_indexes](size_t lhs, size_t rhs)
    {
        return real_indexes->getUInt(lhs) == real_indexes->getUInt(rhs);
    };

    auto equal_by_rank = [real_indexes, &rank_by_index](size_t lhs, size_t rhs)
    {
        const UInt64 lhs_index = real_indexes->getUInt(lhs);
        const UInt64 rhs_index = real_indexes->getUInt(rhs);
        return lhs_index == rhs_index || rank_by_index[lhs_index] == rank_by_index[rhs_index];
    };

    const bool stable = (stability == IColumn::PermutationSortStability::Stable);
    auto update = [&](auto equal_comparator)
    {
        if (stable)
            updatePermutationImpl(limit, res, equal_ranges, LowCardinalityComparator<IndexColumn, true>{*real_indexes, rank_by_index}, equal_comparator, DefaultSort(), DefaultPartialSort());
        else
            updatePermutationImpl(limit, res, equal_ranges, LowCardinalityComparator<IndexColumn, false>{*real_indexes, rank_by_index}, equal_comparator, DefaultSort(), DefaultPartialSort());
    };

    if (has_value_equal_entries)
        update(equal_by_rank);
    else
        update(equal_by_index);
}

void ColumnLowCardinality::updatePermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                        size_t limit, int nan_direction_hint, IColumn::Permutation & res, EqualRanges & equal_ranges) const
{
    IColumn::Permutation dict_perm;
    getDictionary().getNestedColumn()->getPermutation(direction, stability, 0, nan_direction_hint, dict_perm);

    /// This is a paranoid check, but in other places in code empty permutation is used to indicate that no sorting is needed.
    if (dict_perm.size() != getDictionary().size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Dictionary permutation size {} is equal to dictionary size {}. It is a bug.",
            dict_perm.size(), getDictionary().size());
    PaddedPODArray<UInt64> rank_by_index(dict_perm.size());
    /// A floating-point dictionary is not canonicalized, so distinct entries can compare equal: -0.0 and
    /// +0.0, and the different NaN bit patterns. Value-equal entries must share a rank, otherwise equality
    /// by rank is stricter than compareAt and the remaining sort columns never reach such a pair.
    bool has_value_equal_entries = false;
    if (WhichDataType(getDictionary().getNestedNotNullableColumn()->getDataType()).isFloat())
    {
        const IColumnUnique & dict = getDictionary();
        UInt64 rank = 0;
        for (size_t i = 0; i < dict_perm.size(); ++i)
        {
            if (i != 0 && dict.compareAt(dict_perm[i - 1], dict_perm[i], dict, nan_direction_hint) != 0)
                ++rank;
            rank_by_index[dict_perm[i]] = rank;
        }
        has_value_equal_entries = rank + 1 < dict_perm.size();
    }
    else
    {
        for (size_t i = 0; i < dict_perm.size(); ++i)
            rank_by_index[dict_perm[i]] = i;
    }

    /// Dispatch by index column type.
    switch (idx.getSizeOfIndexType())
    {
        case sizeof(UInt8):
            updatePermutationWithIndexType<ColumnUInt8>(stability, limit, rank_by_index, has_value_equal_entries, res, equal_ranges);
            return;
        case sizeof(UInt16):
            updatePermutationWithIndexType<ColumnUInt16>(stability, limit, rank_by_index, has_value_equal_entries, res, equal_ranges);
            return;
        case sizeof(UInt32):
            updatePermutationWithIndexType<ColumnUInt32>(stability, limit, rank_by_index, has_value_equal_entries, res, equal_ranges);
            return;
        case sizeof(UInt64):
            updatePermutationWithIndexType<ColumnUInt64>(stability, limit, rank_by_index, has_value_equal_entries, res, equal_ranges);
            return;
        default: throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of index type for low cardinality column.");
    }
}

void ColumnLowCardinality::getPermutationWithCollation(const Collator & collator, IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                                        size_t limit, int nan_direction_hint, IColumn::Permutation & res) const
{
    getPermutationImpl(direction, stability, limit, nan_direction_hint, res, &collator);
}

void ColumnLowCardinality::updatePermutationWithCollation(const Collator & collator, IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                                        size_t limit, int nan_direction_hint, IColumn::Permutation & res, EqualRanges & equal_ranges) const
{
    bool ascending = direction == IColumn::PermutationSortDirection::Ascending;

    auto comparator = [this, &collator, ascending, stability, nan_direction_hint](size_t lhs, size_t rhs)
    {
        auto nested_column = getDictionary().getNestedColumn();
        size_t lhs_index = getIndexes().getUInt(lhs);
        size_t rhs_index = getIndexes().getUInt(rhs);

        int ret = nested_column->compareAtWithCollation(lhs_index, rhs_index, *nested_column, nan_direction_hint, collator);

        if (unlikely(stability == IColumn::PermutationSortStability::Stable && ret == 0))
            return lhs < rhs;

        if (ascending)
            return ret < 0;
        return ret > 0;
    };

    auto equal_comparator = [this, &collator, nan_direction_hint](size_t lhs, size_t rhs)
    {
        int ret = getDictionary().getNestedColumn()->compareAtWithCollation(getIndexes().getUInt(lhs), getIndexes().getUInt(rhs), *getDictionary().getNestedColumn(), nan_direction_hint, collator);
        return ret == 0;
    };

    updatePermutationImpl(limit, res, equal_ranges, comparator, equal_comparator, DefaultSort(), DefaultPartialSort());
}

size_t ColumnLowCardinality::estimateCardinalityInPermutedRange(PermutationView permutation, const EqualRange & equal_range) const
{
    const size_t range_size = equal_range.size();
    if (range_size <= 1)
        return range_size;

    HashSet<UInt64> elements;
    for (size_t i = equal_range.from; i < equal_range.to; ++i)
    {
        UInt64 index = getIndexes().getUInt(permutation[i]);
        elements.insert(index);
    }
    return elements.size();
}

VectorWithMemoryTracking<MutableColumnPtr> ColumnLowCardinality::scatter(size_t num_columns, SelectorView selector) const
{
    auto columns = getIndexes().scatter(num_columns, selector);
    ColumnPtr global_unique_ptr = IColumn::mutate(dictionary.getColumnUniquePtr());
    for (auto & column : columns)
    {
        auto unique_ptr = global_unique_ptr->cloneEmpty();
        column = ColumnLowCardinality::create(
            std::move(unique_ptr), std::move(column), true, hasSingleDictionaryForPart());
        static_cast<ColumnLowCardinality &>(*column).dictionary.setShared(global_unique_ptr);
    }

    return columns;
}

void ColumnLowCardinality::setSharedDictionary(const ColumnPtr & column_unique)
{
    if (!empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't set ColumnUnique for "
                        "ColumnLowCardinality because is't not empty.");

    dictionary.setShared(column_unique);
    has_single_dictionary_for_part = false;
}

void ColumnLowCardinality::insertDictionaryIndex(UInt64 index)
{
    /// Read the dictionary through the const overload: it is usually shared, and the non-const `WrappedPtr`
    /// accessor would go through `assumeMutableRef` and trip `chassert(use_count() == 1)`.
    const size_t dictionary_size = std::as_const(*this).getDictionary().size();
    if (index >= dictionary_size)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "LowCardinality dictionary index {} is out of range for dictionary of size {}",
            index,
            dictionary_size);

    idx.insertIndex(index);
}

ColumnLowCardinality::MutablePtr ColumnLowCardinality::cutAndCompact(size_t start, size_t length) const
{
    auto sub_indexes = IColumn::mutate(idx.getIndexes()->cut(start, length));
    auto new_column_unique = Dictionary::compact(getDictionary(), sub_indexes);
    return ColumnLowCardinality::create(std::move(new_column_unique), std::move(sub_indexes), /*is_shared=*/false);
}

ColumnLowCardinality::MutablePtr ColumnLowCardinality::compactPreservingEncodings() const
{
    const auto & unique = getDictionary();
    MutableColumnPtr indexes = idx.getIndexes()->cloneResized(idx.size());
    /// `indexes` become positions in `unique_indexes`, the used dictionary positions in the order of their first occurrence.
    const auto unique_indexes = mapUniqueIndex(*indexes);

    auto new_column_unique = unique.cloneEmpty();
    auto & new_unique = static_cast<IColumnUnique &>(*new_column_unique);
    const auto & nested = *unique.getNestedNotNullableColumn();
    /// The new dictionary has no more values than the old one, so the positions fit in the type of the old indexes.
    auto new_positions = indexes->cloneEmpty();
    new_positions->reserve(unique_indexes->size());
    for (size_t i = 0; i < unique_indexes->size(); ++i)
    {
        const UInt64 position = unique_indexes->getUInt(i);
        if (unique.isNullAt(position))
        {
            new_positions->insert(Field(static_cast<UInt64>(new_unique.getNullValueIndex())));
        }
        else
        {
            /// Unlike `uniqueInsertRangeFrom`, `uniqueInsertData` takes the value as it is.
            const auto value = nested.getDataAt(position);
            new_positions->insert(Field(static_cast<UInt64>(new_unique.uniqueInsertData(value.data(), value.size()))));
        }
    }

    return ColumnLowCardinality::create(
        std::move(new_column_unique), IColumn::mutate(new_positions->index(*indexes, 0)), /*is_shared=*/false);
}

void ColumnLowCardinality::compactInplace()
{
    has_single_dictionary_for_part = false;
    auto indexes = idx.detachIndexes();
    dictionary.compact(indexes);
    idx.attachIndexes(std::move(indexes));
}

void ColumnLowCardinality::compactInplaceToNullable()
{
    has_single_dictionary_for_part = false;
    auto indexes = idx.detachIndexes();
    dictionary.compactToNullable(indexes);
    idx.attachIndexes(std::move(indexes));
}

void ColumnLowCardinality::compactIfSharedDictionary()
{
    /// Callers are about to add dictionary values from an unverified source.
    has_single_dictionary_for_part = false;
    if (dictionary.isShared())
        compactInplace();
}


ColumnLowCardinality::DictionaryEncodedColumn
ColumnLowCardinality::getMinimalDictionaryEncodedColumn(UInt64 offset, UInt64 limit) const
{
    MutableColumnPtr sub_indexes = IColumn::mutate(idx.getIndexes()->cut(offset, limit));
    auto indexes_map = mapUniqueIndex(*sub_indexes);
    auto sub_keys = getDictionary().getNestedColumn()->index(*indexes_map, 0);

    return {std::move(sub_keys), std::move(sub_indexes)};
}

ColumnPtr ColumnLowCardinality::getMinimalDictionary(UInt64 offset, UInt64 limit) const
{
    const IColumn & indexes = getIndexes();
    if (offset > indexes.size() || limit > indexes.size() - offset)
        throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND, "Parameters offset = {}, limit = {} are out of bound in "
            "ColumnLowCardinality::getMinimalDictionary method (size() = {}).", offset, limit, indexes.size());

    /// The search needs memory proportional to the dictionary, which may be shared and much larger than the range.
    const size_t dictionary_size = getDictionary().size();
    if (dictionary_size > limit)
        return getMinimalDictionaryEncodedColumn(offset, limit).dictionary;

    const size_t num_special_positions = getDictionary().getNestedTypeDefaultValueIndex() + 1;
    MutableColumnPtr positions;
    switch (idx.getSizeOfIndexType())
    {
        case sizeof(UInt8):
            positions = getUsedPositions(assert_cast<const ColumnUInt8 &>(indexes).getData(), offset, offset + limit, dictionary_size, num_special_positions);
            break;
        case sizeof(UInt16):
            positions = getUsedPositions(assert_cast<const ColumnUInt16 &>(indexes).getData(), offset, offset + limit, dictionary_size, num_special_positions);
            break;
        case sizeof(UInt32):
            positions = getUsedPositions(assert_cast<const ColumnUInt32 &>(indexes).getData(), offset, offset + limit, dictionary_size, num_special_positions);
            break;
        case sizeof(UInt64):
            positions = getUsedPositions(assert_cast<const ColumnUInt64 &>(indexes).getData(), offset, offset + limit, dictionary_size, num_special_positions);
            break;
        default:
            throwUnexpectedLowCardinalityIndexType(idx.getSizeOfIndexType());
    }

    return getDictionary().getNestedColumn()->index(*positions, 0);
}

void ColumnLowCardinality::filterArrayElements(IColumn::Offsets & offsets, FilterView filt)
{
    /// Like `filter` above, writes to the indexes, which the owner of this column has to own uniquely.
    IColumn & indexes = *idx.getIndexesPtr();
    switch (idx.getSizeOfIndexType())
    {
        case sizeof(UInt8): filterArraysImplInPlace<UInt8>(assert_cast<ColumnUInt8 &>(indexes).getData(), offsets, filt); break;
        case sizeof(UInt16): filterArraysImplInPlace<UInt16>(assert_cast<ColumnUInt16 &>(indexes).getData(), offsets, filt); break;
        case sizeof(UInt32): filterArraysImplInPlace<UInt32>(assert_cast<ColumnUInt32 &>(indexes).getData(), offsets, filt); break;
        case sizeof(UInt64): filterArraysImplInPlace<UInt64>(assert_cast<ColumnUInt64 &>(indexes).getData(), offsets, filt); break;
        default: throwUnexpectedLowCardinalityIndexType(idx.getSizeOfIndexType());
    }
}

PaddedPODArray<UInt64> ColumnLowCardinality::getDistinctIndexes(size_t offset, size_t limit) const
{
    /// Work and memory are O(limit), not O(dictionary): MergeTreeIndexAggregatorBloomFilter
    /// calls this once per granule over the same (possibly large) block dictionary. Result
    /// order is arbitrary.
    HashSet<UInt64> seen;

    const IColumn & indexes = getIndexes();
    auto populate = [&](const auto & positions)
    {
        for (size_t i = 0; i < limit; ++i)
            seen.insert(positions[offset + i]);
    };

    switch (idx.getSizeOfIndexType())
    {
        case sizeof(UInt8): populate(assert_cast<const ColumnUInt8 &>(indexes).getData()); break;
        case sizeof(UInt16): populate(assert_cast<const ColumnUInt16 &>(indexes).getData()); break;
        case sizeof(UInt32): populate(assert_cast<const ColumnUInt32 &>(indexes).getData()); break;
        case sizeof(UInt64): populate(assert_cast<const ColumnUInt64 &>(indexes).getData()); break;
        default: throwUnexpectedLowCardinalityIndexType(idx.getSizeOfIndexType());
    }

    PaddedPODArray<UInt64> distinct;
    distinct.reserve(seen.size());
    for (const auto & cell : seen)
        distinct.push_back(cell.getKey());

    return distinct;
}

ColumnPtr ColumnLowCardinality::countKeys() const
{
    const auto & nested_column = getDictionary().getNestedColumn();
    size_t dict_size = nested_column->size();

    auto counter = ColumnUInt64::create(dict_size, 0);
    idx.countRowsInIndexedData(counter->getData());
    return counter;
}

bool ColumnLowCardinality::containsNull() const
{
    return getDictionary().nestedColumnIsNullable() && idx.containsDefault();
}

void ColumnLowCardinality::applyNegatedNullMap(NullMapView map, size_t offset)
{
    if (!nestedIsNullable())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot apply a null map to {} with a non-nullable dictionary", getName());

    if (offset + map.size() != size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Null map of size {} at offset {} does not match {} of size {}",
            map.size(), offset, getName(), size());

    /// Only the null value index is read from the dictionary here; the actual mutation happens on `idx`.
    /// Use the const overload of `getDictionary` so the non-const `WrappedPtr` accessor does not go through
    /// `assumeMutableRef` and trip `chassert(use_count() == 1)` when the dictionary is shared.
    idx.setIndexesWhereMaskZero(map, std::as_const(*this).getDictionary().getNullValueIndex(), offset);
}

ColumnLowCardinality::Dictionary::Dictionary(MutableColumnPtr && column_unique_, bool is_shared)
    : column_unique(std::move(column_unique_)), shared(is_shared)
{
    /// `column_unique` may be shared with the source column when called from
    /// `create(const ColumnPtr &, const ColumnPtr &, bool)`, so the non-const
    /// `WrappedPtr::operator*` would go through `assumeMutableRef` and trip
    /// `chassert(use_count() == 1)`. Use the const overload — `checkColumn`
    /// only needs read access for type verification.
    checkColumn(*std::as_const(column_unique));
}
ColumnLowCardinality::Dictionary::Dictionary(ColumnPtr column_unique_, bool is_shared)
    : column_unique(std::move(column_unique_)), shared(is_shared)
{
    checkColumn(*std::as_const(column_unique));
}

void ColumnLowCardinality::Dictionary::setShared(const ColumnPtr & column_unique_)
{
    checkColumn(*column_unique_);

    column_unique = column_unique_;
    shared = true;
}

void ColumnLowCardinality::Dictionary::compact(MutableColumnPtr & indexes)
{
    /// `column_unique` is by definition shared here (we only compact in place when `shared` is true),
    /// so the non-const `getColumnUnique()` would trip the `use_count() == 1` assertion in `assumeMutableRef`.
    /// Borrow it as `const`: the compact helper only reads from it and we replace `column_unique` with a
    /// freshly-built compact dictionary below.
    const auto & const_unique_ptr = column_unique;
    const auto & const_unique = static_cast<const IColumnUnique &>(*const_unique_ptr);
    column_unique = compact(const_unique, indexes);
    shared = false;
}

void ColumnLowCardinality::Dictionary::compactToNullable(MutableColumnPtr & indexes)
{
    const auto & const_unique_ptr = column_unique;
    const auto & const_unique = static_cast<const IColumnUnique &>(*const_unique_ptr);
    column_unique = compactToNullable(const_unique, indexes);
    shared = false;
}

MutableColumnPtr ColumnLowCardinality::Dictionary::compact(const IColumnUnique & unique, MutableColumnPtr & indexes)
{
    auto new_column_unique = unique.cloneEmpty();
    auto & new_unique = static_cast<IColumnUnique &>(*new_column_unique);

    auto unique_indexes = mapUniqueIndex(*indexes);
    auto sub_keys = unique.getNestedColumn()->index(*unique_indexes, 0);
    auto new_indexes = new_unique.uniqueInsertRangeFrom(*sub_keys, 0, sub_keys->size());

    indexes = IColumn::mutate(new_indexes->index(*indexes, 0));
    return new_column_unique;
}

MutableColumnPtr ColumnLowCardinality::Dictionary::compactToNullable(const IColumnUnique & unique, MutableColumnPtr & indexes)
{
    auto new_column_unique = unique.cloneEmptyNullable();
    auto & new_unique = static_cast<IColumnUnique &>(*new_column_unique);

    auto unique_indexes = mapUniqueIndex(*indexes);
    auto sub_keys = unique.getNestedColumn()->index(*unique_indexes, 0);
    auto new_indexes = new_unique.uniqueInsertRangeFrom(*sub_keys, 0, sub_keys->size());

    indexes = IColumn::mutate(new_indexes->index(*indexes, 0));
    return new_column_unique;
}

ColumnPtr ColumnLowCardinality::cloneWithDefaultOnNull() const
{
    if (!nestedIsNullable())
        return getPtr();

    auto res = cloneEmpty();
    auto & lc_res = assert_cast<ColumnLowCardinality &>(*res);
    lc_res.nestedRemoveNullable();
    size_t end = size();
    size_t start = 0;
    while (start < end)
    {
        size_t next_null_index = start;
        while (next_null_index < end && !isNullAt(next_null_index))
            ++next_null_index;

        if (next_null_index != start)
            lc_res.insertRangeFrom(*this, start, next_null_index - start);

        if (next_null_index < end)
            lc_res.insertDefault();

        start = next_null_index + 1;
    }

    return res;
}

bool isColumnLowCardinalityNullable(const IColumn & column)
{
    if (const auto * lc_column = checkAndGetColumn<ColumnLowCardinality>(&column))
        return lc_column->nestedIsNullable();
    return false;
}

}
