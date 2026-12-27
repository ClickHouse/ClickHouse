#include <Columns/ColumnIndex.h>
#include <Columns/ColumnsCommon.h>
#include <Common/iota.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <DataTypes/NumberTraits.h>
#include <base/demangle.h>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/HashMap.h>

#include <algorithm>
#include <array>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
    extern const int LOGICAL_ERROR;
    extern const int PARAMETER_OUT_OF_BOUND;
}


ColumnIndex::ColumnIndex() : indexes(ColumnUInt8::create()), size_of_type(sizeof(UInt8))
{
}

ColumnIndex::ColumnIndex(MutableColumnPtr && indexes_) : indexes(std::move(indexes_))
{
    updateSizeOfType();
}

ColumnIndex::ColumnIndex(ColumnPtr indexes_) : indexes(std::move(indexes_))
{
    updateSizeOfType();
}

namespace
{

/// It is a function of its own that is not inlined, and it takes the size by value, so that the callers of
/// `callForType` do not need a frame for the arguments of the message: `getIndexAt` is called for every row.
[[noreturn]] NO_INLINE void throwUnexpectedSizeOfIndexType(size_t size_of_type)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of index type: {}", size_of_type);
}

/// Whether every index of `[begin, end)` is equal to the previous one or is greater by one. The difference wraps
/// around on purpose when an index goes back to an earlier row: then it is large and the check fails. The wraparound
/// keeps the loop free of branches, so that it vectorizes.
template <typename IndexType>
NO_SANITIZE_UNSIGNED_OVERFLOW bool indexesAreConsecutive(const IndexType * data, size_t begin, size_t end)
{
    bool consecutive = true;
    for (size_t i = begin; i < end; ++i)
        consecutive &= static_cast<IndexType>(data[i] - data[i - 1]) <= 1;
    return consecutive;
}

}

template <typename Callback>
void ColumnIndex::callForType(Callback && callback, size_t size_of_type)
{
    switch (size_of_type)
    {
        case sizeof(UInt8): { callback(UInt8()); break; }
        case sizeof(UInt16): { callback(UInt16()); break; }
        case sizeof(UInt32): { callback(UInt32()); break; }
        case sizeof(UInt64): { callback(UInt64()); break; }
        default: throwUnexpectedSizeOfIndexType(size_of_type);
    }
}

size_t ColumnIndex::getSizeOfIndexType(const IColumn & column, size_t hint)
{
    auto check_for = [&](auto type) { return typeid_cast<const ColumnVector<decltype(type)> *>(&column) != nullptr; };
    auto try_get_size_for = [&](auto type) -> size_t { return check_for(type) ? sizeof(decltype(type)) : 0; };

    if (hint)
    {
        size_t size = 0;
        callForType([&](auto type) { size = try_get_size_for(type); }, hint);

        if (size)
            return size;
    }

    if (auto size = try_get_size_for(UInt8()))
        return size;
    if (auto size = try_get_size_for(UInt16()))
        return size;
    if (auto size = try_get_size_for(UInt32()))
        return size;
    if (auto size = try_get_size_for(UInt64()))
        return size;

    throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Unexpected indexes type for ColumnLowCardinality. Expected UInt, got {}",
                    column.getName());
}

void ColumnIndex::attachIndexes(MutableColumnPtr indexes_)
{
    indexes = std::move(indexes_);
    updateSizeOfType();
}

template <typename IndexType>
typename ColumnVector<IndexType>::Container & ColumnIndex::getIndexesData()
{
    auto * positions_ptr = typeid_cast<ColumnVector<IndexType> *>(indexes.get());
    if (!positions_ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid indexes type for ColumnLowCardinality. Expected UInt{}, got {}",
                        8 * sizeof(IndexType), indexes->getName());

    return positions_ptr->getData();
}

template <typename IndexType>
typename ColumnVector<IndexType>::ContainerView ColumnIndex::getIndexesData() const
{
    const auto * positions_ptr = typeid_cast<const ColumnVector<IndexType> *>(indexes.get());
    if (!positions_ptr)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid indexes type for ColumnLowCardinality. Expected UInt{}, got {}",
                        8 * sizeof(IndexType), indexes->getName());

    return positions_ptr->getData();
}

template <typename IndexType>
void ColumnIndex::convertIndexes()
{
    auto convert = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        auto & data = getIndexesData<CurIndexType>();

        if (sizeof(CurIndexType) > sizeof(IndexType))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Converting indexes to smaller type: from {} to {}",
                            sizeof(CurIndexType), sizeof(IndexType));

        if (sizeof(CurIndexType) != sizeof(IndexType))
        {
            size_t size = data.size();
            auto new_indexes = ColumnVector<IndexType>::create(size);
            auto & new_data = new_indexes->getData();

            /// TODO: Optimize with SSE?
            for (size_t i = 0; i < size; ++i)
                new_data[i] = static_cast<IndexType>(data[i]);

            indexes = std::move(new_indexes);
            size_of_type = sizeof(IndexType);
        }
    };

    callForType(std::move(convert), size_of_type);

    checkSizeOfType();
}

void ColumnIndex::expandType()
{
    auto expand = [&](auto type)
    {
        using CurIndexType = decltype(type);
        constexpr auto next_size = NumberTraits::nextSize(sizeof(CurIndexType));
        if (next_size == sizeof(CurIndexType))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't expand indexes type for ColumnLowCardinality from type: {}",
                            demangle(typeid(CurIndexType).name()));

        using NewIndexType = typename NumberTraits::Construct<false, false, next_size>::Type;
        convertIndexes<NewIndexType>();
    };

    callForType(std::move(expand), size_of_type);
}

size_t ColumnIndex::getMaxIndexForCurrentType() const
{
    chassert(size_of_type == 1 || size_of_type == 2 || size_of_type == 4 || size_of_type == 8);
    /// Shifting by 64 is undefined, and this is called per inserted value, so no `callForType` here.
    if (size_of_type == sizeof(UInt64))
        return std::numeric_limits<UInt64>::max();
    return (1ULL << (8 * size_of_type)) - 1;
}

size_t ColumnIndex::getIndexAt(size_t row) const
{
    size_t index = 0;
    auto get_index = [&](auto type)
    {
        using CurIndexType = decltype(type);
        /// `size_of_type` tracks the type of `indexes` (see `insertIndex`), so this is `static_cast` in release.
        /// `getIndexesData` would run a `typeid_cast` instead, and when it is not inlined, every call of it sets up
        /// a frame. This is the per-row path: sorting a `ColumnReplicated` calls it twice per comparison.
        index = assert_cast<const ColumnVector<CurIndexType> &>(*indexes).getData()[row];
    };

    callForType(std::move(get_index), size_of_type);
    return index;
}

void ColumnIndex::setIndexesWhereMaskZero(IColumn::FilterView mask, UInt64 value, size_t offset)
{
    if (offset + mask.size() != size())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Mask of size {} at offset {} does not match ColumnIndex of size {}",
            mask.size(), offset, size());
    chassert(value <= getMaxIndexForCurrentType());

    auto set_value = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        auto & data = getIndexesData<CurIndexType>();
        const auto typed_value = static_cast<CurIndexType>(value);
        for (size_t row = 0, rows = mask.size(); row < rows; ++row)
        {
            if (!mask[row])
                data[offset + row] = typed_value;
        }
    };

    callForType(std::move(set_value), size_of_type);
}


void ColumnIndex::insertIndex(size_t index)
{
    while (index > getMaxIndexForCurrentType())
        expandType();

    auto insert = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        /// `size_of_type` tracks the type of `indexes` and `expandType` keeps the two in sync, so
        /// this is `static_cast` in release. `getIndexesData` would run a `typeid_cast` instead, and
        /// this is the per-value path.
        assert_cast<ColumnVector<CurIndexType> *>(indexes.get())->getData().push_back(static_cast<CurIndexType>(index));
    };

    callForType(std::move(insert), size_of_type);

    /// Same invariant, so re-deriving it from `indexes` is a debug-only check here.
    chassert(size_of_type == getSizeOfIndexType(*indexes, size_of_type));
}

void ColumnIndex::insertManyIndexes(size_t index, size_t length)
{
    while (index > getMaxIndexForCurrentType())
        expandType();

    auto insert = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        auto & indexes_data = getIndexesData<CurIndexType>();
        indexes_data.resize_fill(indexes_data.size() + length, static_cast<CurIndexType>(index));
    };

    callForType(std::move(insert), size_of_type);

    checkSizeOfType();
}

void ColumnIndex::insertIndexesRange(const IColumn & column, size_t offset, size_t limit)
{
    auto insert_for_type = [&](auto type)
    {
        using ColumnType = decltype(type);
        const auto * column_ptr = typeid_cast<const ColumnVector<ColumnType> *>(&column);

        if (!column_ptr)
            return false;

        if (size_of_type < sizeof(ColumnType))
            convertIndexes<ColumnType>();

        if (size_of_type == sizeof(ColumnType))
            indexes->insertRangeFrom(column, offset, limit);
        else
        {
            const size_t column_size = column_ptr->size();
            if (offset > column_size || limit > column_size - offset)
                throw Exception(
                    ErrorCodes::PARAMETER_OUT_OF_BOUND,
                    "Parameters offset = {}, limit = {} are out of bound in ColumnIndex::insertIndexesRange method "
                    "(column.size() = {})",
                    offset,
                    limit,
                    column_size);

            auto copy = [&](auto cur_type)
            {
                using CurIndexType = decltype(cur_type);
                auto & indexes_data = getIndexesData<CurIndexType>();

                size_t size = indexes_data.size();
                indexes_data.resize(size + limit);

                /// The span is taken after the resize: `column` can be the column of indexes itself.
                const auto & column_data = column_ptr->getData();
                for (size_t i = 0; i < limit; ++i)
                    indexes_data[size + i] = static_cast<CurIndexType>(column_data[offset + i]);
            };

            callForType(std::move(copy), size_of_type);
        }

        return true;
    };

    if (!insert_for_type(UInt8()) &&
        !insert_for_type(UInt16()) &&
        !insert_for_type(UInt32()) &&
        !insert_for_type(UInt64()))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Invalid column for ColumnLowCardinality index. Expected UInt, got {}",
                        column.getName());

    checkSizeOfType();
}

void ColumnIndex::insertIndexesRangeWithShift(const IColumn & column, size_t offset, size_t limit, size_t shift, size_t max_result_index)
{
    while (max_result_index > getMaxIndexForCurrentType())
        expandType();

    auto insert_for_type = [&]<typename ColumnType>(ColumnType /*type_value*/)
    {
        const auto * column_ptr = typeid_cast<const ColumnVector<ColumnType> *>(&column);

        if (!column_ptr)
            return false;

        auto copy = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
        {
            auto & indexes_data = getIndexesData<CurIndexType>();

            size_t size = indexes_data.size();
            indexes_data.resize(size + limit);

            /// The span is taken after the resize: `column` can be the column of indexes itself.
            const auto & column_data = column_ptr->getData();
            for (size_t i = 0; i < limit; ++i)
                indexes_data[size + i] = static_cast<CurIndexType>(static_cast<CurIndexType>(column_data[offset + i]) + shift);
        };

        callForType(std::move(copy), size_of_type);

        return true;
    };

    if (!insert_for_type(UInt8()) &&
        !insert_for_type(UInt16()) &&
        !insert_for_type(UInt32()) &&
        !insert_for_type(UInt64()))
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Invalid column for ColumnLowCardinality index. Expected UInt, got {}",
                        column.getName());

    checkSizeOfType();
}

void ColumnIndex::callForIndexes(std::function<void(size_t, size_t)> && callback, size_t start, size_t end) const
{
    auto callback_for_type = [&](auto cur_type)
    {
        using CurIndexType = decltype(cur_type);
        const auto & data = getIndexesData<CurIndexType>();
        for (size_t i = start; i != end; ++i)
            callback(i, data[i]);
    };

    callForType(std::move(callback_for_type), size_of_type);
}

std::optional<IColumn::Filter> ColumnIndex::buildUsedRowsFilter(size_t indexed_data_size) const
{
    size_t used_rows = 0;
    IColumn::Filter filter(indexed_data_size, 0);
    auto create_filter = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        const auto & data = getIndexesData<CurIndexType>();
        for (size_t i = 0; i != data.size(); ++i)
            if (!filter[data[i]])
            {
                filter[data[i]] = 1;
                ++used_rows;
                if (used_rows == indexed_data_size)
                    return;
            }
    };

    callForType(std::move(create_filter), size_of_type);

    if (used_rows == indexed_data_size)
        return std::nullopt;

    return filter;
}

/// A selector for `index`, which sizes `String` data exactly, unlike the average-length reserve of `filter`.
ColumnPtr ColumnIndex::buildUsedRowsSelector(const IColumn::Filter & filter, size_t used_rows) const
{
    ColumnPtr selector;
    auto create_selector = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        auto column = ColumnVector<CurIndexType>::create();
        auto & data = column->getData();
        data.reserve_exact(used_rows);

        static constexpr size_t SIMD_BYTES = 64;
        const size_t size = filter.size();
        const size_t size_aligned = size / SIMD_BYTES * SIMD_BYTES;
        size_t i = 0;
        for (; i < size_aligned; i += SIMD_BYTES)
            for (UInt64 mask = bytes64MaskToBits64Mask(filter.data() + i); mask; mask &= mask - 1)
                data.push_back(static_cast<CurIndexType>(i + std::countr_zero(mask)));
        for (; i < size; ++i)
            if (filter[i])
                data.push_back(static_cast<CurIndexType>(i));

        selector = std::move(column);
    };

    callForType(std::move(create_selector), size_of_type);

    return selector;
}

size_t ColumnIndex::compactIndexes(IColumn::FilterView filter, size_t indexed_data_size)
{
    size_t result_size = 0;
    auto adjust_indexes = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        PaddedPODArray<CurIndexType> indexes_remapping(indexed_data_size);
        size_t new_index = 0;
        for (size_t i = 0; i != filter.size(); ++i)
        {
            if (filter[i])
            {
                indexes_remapping[i] = static_cast<CurIndexType>(new_index);
                ++new_index;
            }
        }
        auto & data = getIndexesData<CurIndexType>();
        for (size_t i = 0; i != data.size(); ++i)
            data[i] = indexes_remapping[data[i]];

        result_size = new_index;
    };

    callForType(std::move(adjust_indexes), size_of_type);

    return result_size;
}

ColumnPtr ColumnIndex::removeUnusedRowsInIndexedData(const ColumnPtr & indexed_data)
{
    /// First, create a filter for indexed data to filter out all unused rows.
    size_t indexed_data_size = indexed_data->size();
    auto filter_opt = buildUsedRowsFilter(indexed_data_size);
    if (!filter_opt.has_value())
        return indexed_data;

    IColumn::Filter & filter = filter_opt.value();

    /// Second, adjust indexes.
    size_t used_rows = compactIndexes(filter, indexed_data_size);

    return indexed_data->index(*buildUsedRowsSelector(filter, used_rows), 0);
}

void ColumnIndex::removeUnusedRowsInIndexedData(MutableColumnPtr & indexed_data)
{
    /// First, create a filter for indexed data to filter out all unused rows.
    size_t indexed_data_size = indexed_data->size();
    auto filter_opt = buildUsedRowsFilter(indexed_data_size);
    if (!filter_opt.has_value())
        return;

    IColumn::Filter & filter = filter_opt.value();

    /// Second, adjust indexes.
    compactIndexes(filter, indexed_data_size);

    indexed_data->filter(filter);
}

ColumnIndex::CompactIndexedColumnsResult ColumnIndex::buildCompactIndexedColumns(const Columns & indexed_columns) const
{
    if (indexed_columns.empty())
        return {getIndexes(), indexed_columns};

    size_t indexed_data_size = indexed_columns[0]->size();
    for (size_t i = 1; i < indexed_columns.size(); ++i)
        chassert(indexed_columns[i]->size() == indexed_data_size);

    /// First, create a filter for indexed data to filter out all unused rows.
    auto filter_opt = buildUsedRowsFilter(indexed_data_size);
    if (!filter_opt.has_value())
        return {getIndexes(), indexed_columns};

    IColumn::Filter & filter = filter_opt.value();

    /// Second, adjust indexes.
    ColumnIndex compact_column_index(IColumn::mutate(getIndexes()));
    size_t used_rows = compact_column_index.compactIndexes(filter, indexed_data_size);
    auto selector = buildUsedRowsSelector(filter, used_rows);

    Columns filtered_columns;
    filtered_columns.reserve(indexed_columns.size());
    for (const auto & column : indexed_columns)
        filtered_columns.push_back(column->index(*selector, 0));

    return {compact_column_index.getIndexes(), filtered_columns};
}

void ColumnIndex::getIndexesByMask(IColumn::Offsets & result_indexes, PaddedSpan<const UInt8> mask, size_t start, size_t end) const
{
    auto create_filter = [&](auto cur_type)
    {
        using CurIndexType = decltype(cur_type);
        const auto & data = getIndexesData<CurIndexType>();
        for (size_t i = start; i != end; ++i)
        {
            if (mask[data[i]])
                result_indexes.push_back(i);
        }
    };

    callForType(std::move(create_filter), size_of_type);
}


void ColumnIndex::insertIndexesRange(size_t start, size_t length)
{
    if (length == 0)
        return;

    size_t max_index = start + length - 1;
    while (max_index > getMaxIndexForCurrentType())
        expandType();

    auto insert = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        auto & indexes_data = getIndexesData<CurIndexType>();
        indexes_data.reserve(indexes_data.size() + length);
        size_t end = start + length;
        for (size_t index = start; index != end; ++index)
            indexes_data.push_back(static_cast<CurIndexType>(index));
    };

    callForType(std::move(insert), size_of_type);

    checkSizeOfType();
}

void ColumnIndex::insertIndexes(const UInt32 * new_indexes, size_t length, size_t max_index)
{
    if (length == 0)
        return;

    while (max_index > getMaxIndexForCurrentType())
        expandType();

    auto insert = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        auto & indexes_data = getIndexesData<CurIndexType>();
        const size_t old_size = indexes_data.size();
        indexes_data.resize(old_size + length);
        CurIndexType * out = indexes_data.data() + old_size;
        for (size_t i = 0; i < length; ++i)
            out[i] = static_cast<CurIndexType>(new_indexes[i]);
    };

    callForType(std::move(insert), size_of_type);

    checkSizeOfType();
}

void ColumnIndex::resizeAssumeReserve(size_t n)
{
    auto resize = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        auto & indexes_data = getIndexesData<CurIndexType>();
        indexes_data.resize_assume_reserved(n);
    };

    callForType(std::move(resize), size_of_type);
}

void ColumnIndex::checkSizeOfType()
{
    if (size_of_type != getSizeOfIndexType(*indexes, size_of_type))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid size of type. Expected {}, but indexes are {}",
                        8 * size_of_type, indexes->getName());
}

void ColumnIndex::countRowsInIndexedData(ColumnUInt64::Container & counts) const
{
    auto counter = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        const auto & data = getIndexesData<CurIndexType>();
        for (auto pos : data)
            ++counts[pos];
    };
    callForType(std::move(counter), size_of_type);
}

ColumnIndex::UsedRows ColumnIndex::getUsedRows(size_t start, size_t end, size_t indexed_data_size, PaddedPODArray<UInt32> * positions) const
{
    static constexpr UInt32 not_used = std::numeric_limits<UInt32>::max();

    const size_t num_rows = end - start;
    if (num_rows >= not_used)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Too many rows ({}) to find the used rows of the indexed data", num_rows);

    auto rows_column = ColumnUInt64::create();
    auto & rows = rows_column->getData();

    PaddedPODArray<UInt32> own_positions;
    if (!positions)
        positions = &own_positions;
    positions->resize(num_rows);
    UInt32 * positions_data = positions->data();

    auto find = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        const auto & data = getIndexesData<CurIndexType>();

        /// The rows of the indexed data are often used all, and in their order: the first use of a row comes after
        /// the first use of the previous one. It is so for a column whose equal values were found while it was read
        /// and for a block that a join has replicated. Then the positions are the indexes, and it is found out
        /// without a table. The first row is used first then.
        if (num_rows != 0 && indexed_data_size <= num_rows && data[start] == 0)
        {
            /// A join or an array join repeats every row in place, so every index is equal to the previous one or is
            /// greater by one. This is checked first, because the check vectorizes, while the general one below goes
            /// through a chain of dependent operations, which is slower than the table. It stops at the first chunk
            /// where an index goes back to an earlier row.
            static constexpr size_t chunk_size = 256;
            bool consecutive = true;
            for (size_t chunk_begin = 1; consecutive && chunk_begin < num_rows; chunk_begin += chunk_size)
            {
                const size_t chunk_end = std::min(num_rows, chunk_begin + chunk_size);
                consecutive = indexesAreConsecutive(data.data() + start, chunk_begin, chunk_end);
            }

            if (consecutive)
            {
                /// Otherwise the last rows of the indexed data are not used.
                if (static_cast<size_t>(data[start + num_rows - 1]) + 1 == indexed_data_size)
                {
                    for (size_t i = 0; i < num_rows; ++i)
                        positions_data[i] = static_cast<UInt32>(data[start + i]);
                    rows.resize(indexed_data_size);
                    iota(rows.data(), rows.size(), UInt64(0));
                    return;
                }
            }
            else
            {
                size_t next_row = 0;
                bool in_order = true;
                for (size_t i = 0; i < num_rows; ++i)
                {
                    const size_t row = data[start + i];
                    in_order &= row <= next_row;
                    next_row += row == next_row;
                    positions_data[i] = static_cast<UInt32>(row);
                }

                if (in_order && next_row == indexed_data_size)
                {
                    rows.resize(indexed_data_size);
                    iota(rows.data(), rows.size(), UInt64(0));
                    return;
                }
            }
        }

        /// A table of positions by the row of the indexed data. But the indexed data may be much larger than the range
        /// (the right table of a join, which all blocks share): then the table would take its memory and time for every range.
        if (indexed_data_size <= 4 * num_rows + 1024)
        {
            PaddedPODArray<UInt32> position_by_row(indexed_data_size, not_used);
            for (size_t i = 0; i < num_rows; ++i)
            {
                const size_t row = data[start + i];
                chassert(row < indexed_data_size);
                UInt32 & position = position_by_row[row];
                if (position == not_used)
                {
                    position = static_cast<UInt32>(rows.size());
                    rows.push_back(row);
                }
                positions_data[i] = position;
            }
        }
        else
        {
            HashMap<UInt64, UInt32> position_by_row;
            for (size_t i = 0; i < num_rows; ++i)
            {
                const UInt64 row = data[start + i];
                typename HashMap<UInt64, UInt32>::LookupResult it = nullptr;
                bool inserted = false;
                position_by_row.emplace(row, it, inserted);
                if (inserted)
                {
                    it->getMapped() = static_cast<UInt32>(rows.size());
                    rows.push_back(row);
                }
                positions_data[i] = it->getMapped();
            }
        }
    };
    callForType(std::move(find), size_of_type);

    bool is_identity = rows.size() == indexed_data_size;
    for (size_t i = 0; is_identity && i < rows.size(); ++i)
        is_identity = rows[i] == i;

    return {.rows = std::move(rows_column), .is_identity = is_identity};
}

bool ColumnIndex::hasManyRepeatedRows(size_t start, size_t end, size_t indexed_data_size) const
{
    const size_t num_rows = end - start;
    if (num_rows < 2)
        return false;

    /// The rows refer to at most `indexed_data_size` rows of the indexed data, so the rest of them repeat.
    if (indexed_data_size < num_rows && (num_rows - indexed_data_size) * 3 >= num_rows)
        return true;

    /// Otherwise look at a few windows of adjacent rows, spread over the range. The rows that a join or an array join
    /// repeats are adjacent, and the rows of a small dictionary repeat within a window as well.
    static constexpr size_t window_size = 64;
    static constexpr size_t max_windows = 8;

    const size_t rows_in_window = std::min(num_rows, window_size);
    const size_t num_windows = std::min(num_rows / rows_in_window, max_windows);

    size_t repeated = 0;
    auto count = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        const auto & data = getIndexesData<CurIndexType>();
        std::array<CurIndexType, window_size> window{};
        for (size_t i = 0; i < num_windows; ++i)
        {
            /// The first window is at the beginning of the range and the last one is at its end.
            const size_t offset = num_windows == 1 ? 0 : i * (num_rows - rows_in_window) / (num_windows - 1);
            std::copy_n(data.data() + start + offset, rows_in_window, window.begin());
            std::sort(window.begin(), window.begin() + rows_in_window);
            const auto different_end = std::unique(window.begin(), window.begin() + rows_in_window);
            repeated += rows_in_window - static_cast<size_t>(different_end - window.begin());
        }
    };
    callForType(std::move(count), size_of_type);

    /// A third, not a half. Skipping the rows starts to pay off when every row is repeated twice,
    /// and a window that starts between the two copies of a row has one repeated row less than a half of its rows.
    return repeated * 3 >= rows_in_window * num_windows;
}

bool ColumnIndex::containsDefault() const
{
    bool contains = false;

    auto check_contains_default = [&](auto x)
    {
        using CurIndexType = decltype(x);
        const auto & data = getIndexesData<CurIndexType>();
        for (auto pos : data)
        {
            if (pos == 0)
            {
                contains = true;
                break;
            }
        }
    };

    callForType(std::move(check_contains_default), size_of_type);
    return contains;
}

size_t ColumnIndex::countRuns(size_t max_runs) const
{
    size_t runs = 0;

    auto count_runs = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        const auto & data = getIndexesData<CurIndexType>();
        if (data.empty() || max_runs == 0)
            return;
        runs = 1;
        for (size_t row = 1; row < data.size() && runs < max_runs; ++row)
            runs += data[row] != data[row - 1];
    };

    callForType(std::move(count_runs), size_of_type);
    return runs;
}

void ColumnIndex::computeHashInto(
    PaddedSpan<const UInt32> dict_hash, size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const
{
    const UInt32 * dict_hash_data = dict_hash.data();

    auto gather = [&](auto x)
    {
        using CurIndexType = decltype(x);
        const auto & data = getIndexesData<CurIndexType>();

        for (size_t i = row_begin; i < row_end; ++i)
        {
            const UInt32 value = dict_hash_data[data[i]];
            UInt32 & out = hash_out[i - row_begin];
            out = initial ? value : combineWeakHash32(value, out);
        }
    };

    callForType(std::move(gather), size_of_type);
}

void ColumnIndex::collectSerializedValueSizes(
    PaddedPODArray<UInt64> & sizes, PaddedSpan<const UInt64> dict_sizes) const
{
    auto func = [&](auto x)
    {
        using CurIndexType = decltype(x);
        const auto & data = getIndexesData<CurIndexType>();

        size_t rows = sizes.size();
        for (size_t i = 0; i < rows; ++i)
            sizes[i] += dict_sizes[data[i]];
    };
    callForType(std::move(func), size_of_type);
}

void ColumnIndex::expand(IColumn::FilterView mask, bool inverted)
{
    indexes->expand(mask, inverted);
}

}
