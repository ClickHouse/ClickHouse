#include <Columns/ColumnIndex.h>
#include <Columns/ColumnsCommon.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <DataTypes/NumberTraits.h>
#include <base/demangle.h>
#include <base/sort.h>
#include <Common/HashTable/Hash.h>

#include <type_traits>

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

ColumnPtr ColumnIndex::createFromOffsets(IColumn::OffsetsView offsets)
{
    auto expand = [&]<typename T>() -> ColumnPtr
    {
        auto result = ColumnVector<T>::create();
        auto & data = result->getData();
        if (!offsets.empty())
            data.reserve_exact(offsets.back());
        for (size_t i = 0; i < offsets.size(); ++i)
            data.resize_fill(offsets[i], static_cast<T>(i));
        return result;
    };

    if (offsets.size() <= std::numeric_limits<UInt8>::max())
        return expand.template operator()<UInt8>();
    if (offsets.size() <= std::numeric_limits<UInt16>::max())
        return expand.template operator()<UInt16>();
    if (offsets.size() <= std::numeric_limits<UInt32>::max())
        return expand.template operator()<UInt32>();
    return expand.template operator()<UInt64>();
}

bool ColumnIndex::equals(const ColumnIndex & other) const
{
    return indexes.get() == other.indexes.get()
        || (size_of_type == other.size_of_type && indexes->getRawData() == other.indexes->getRawData());
}

bool ColumnIndex::isIdentity() const
{
    return visitIndexes([](const auto & data)
    {
        for (size_t row = 0; row < data.size(); ++row)
            if (data[row] != row)
                return false;
        return true;
    });
}

namespace
{

/// It is a function of its own that is not inlined, and it takes the size by value, so that the callers of
/// `callForType` do not need a frame for the arguments of the message: `getIndexAt` is called for every row.
[[noreturn]] NO_INLINE void throwUnexpectedSizeOfIndexType(size_t size_of_type)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected size of index type: {}", size_of_type);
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

ColumnIndex::UsedRows ColumnIndex::getUsedRows(size_t indexed_data_size, bool inverted) const
{
    size_t used_rows = 0;
    IColumn::Filter filter(indexed_data_size, inverted);
    visitIndexes([&](const auto & data)
    {
        /// The first occurrence of a position is hard to predict. Count it without branching
        /// and check for a complete dictionary once per batch.
        constexpr size_t batch = 256;
        for (size_t begin = 0; begin < data.size(); begin += batch)
        {
            const size_t end = std::min(begin + batch, data.size());
            for (size_t i = begin; i < end; ++i)
            {
                auto & bit = filter[data[i]];
                used_rows += bit == inverted;
                bit = !inverted;
            }
            if (used_rows == indexed_data_size)
                return;
        }
    });

    if (used_rows == indexed_data_size)
        return {used_rows, std::nullopt};
    return {used_rows, std::move(filter)};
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

void ColumnIndex::compactIndexes(IColumn::FilterView filter)
{
    auto adjust_indexes = [&]<typename CurIndexType>(CurIndexType /*type_value*/)
    {
        PaddedPODArray<CurIndexType> indexes_remapping(filter.size());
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
    };

    callForType(std::move(adjust_indexes), size_of_type);
}

ColumnPtr ColumnIndex::removeUnusedRowsInIndexedData(const ColumnPtr & indexed_data)
{
    const auto used = getUsedRows(indexed_data->size());
    if (!used.filter)
        return indexed_data;

    compactIndexes(*used.filter);
    return indexed_data->index(*buildUsedRowsSelector(*used.filter, used.count), 0);
}

ColumnIndex::Selection ColumnIndex::buildSelection(size_t indexed_data_size) const
{
    return buildSelectionImpl(indexed_data_size, nullptr);
}

ColumnIndex::Compaction ColumnIndex::buildCompaction(size_t indexed_data_size) const
{
    ColumnPtr compact_indexes;
    auto selection = buildSelectionImpl(indexed_data_size, &compact_indexes);
    return {std::move(selection), std::move(compact_indexes)};
}

ColumnIndex::Selection ColumnIndex::buildSelectionImpl(size_t indexed_data_size, ColumnPtr * compact_indexes) const
{
    /// For a small slice, even a one-byte filter per dictionary entry can cost more than
    /// a permutation of the rows. Without an output mapping, sort the positions directly.
    if (indexed_data_size / sizeof(size_t) > size())
    {
        if (!compact_indexes)
            return visitIndexes([](const auto & data) -> Selection
            {
                using Index = std::remove_cvref_t<decltype(data[0])>;
                auto positions = ColumnVector<Index>::create();
                auto & selected = positions->getData();
                selected.assign(data.begin(), data.end());
                ::sort(selected.begin(), selected.end());
                selected.resize(std::unique(selected.begin(), selected.end()) - selected.begin());
                return {.compact_size = selected.size(), .selection = ColumnPtr(std::move(positions))};
            });

        /// Sort row numbers by position so each new index goes back to its original row.
        IColumn::Permutation order;
        indexes->getPermutation(IColumn::PermutationSortDirection::Ascending, IColumn::PermutationSortStability::Unstable, 0, 1, order);
        return visitIndexes([&](const auto & data) -> Selection
        {
            using Index = std::remove_cvref_t<decltype(data[0])>;
            auto positions = ColumnVector<Index>::create();
            auto remapped = ColumnVector<Index>::create(data.size());
            auto & selected = positions->getData();
            selected.reserve(data.size());
            for (size_t row : order)
            {
                chassert(data[row] < indexed_data_size);
                if (selected.empty() || selected.back() != data[row])
                    selected.push_back(data[row]);
                remapped->getData()[row] = static_cast<Index>(selected.size() - 1);
            }
            *compact_indexes = std::move(remapped);
            return {.compact_size = selected.size(), .selection = ColumnPtr(std::move(positions))};
        });
    }

    const auto used = getUsedRows(indexed_data_size);
    if (!used.filter)
    {
        if (compact_indexes)
            *compact_indexes = getIndexes();
        return {.compact_size = indexed_data_size, .selection = nullptr};
    }

    if (compact_indexes)
    {
        ColumnIndex compact_column_index(IColumn::mutate(getIndexes()));
        compact_column_index.compactIndexes(*used.filter);
        *compact_indexes = compact_column_index.getIndexes();
    }
    return {.compact_size = used.count, .selection = buildUsedRowsSelector(*used.filter, used.count)};
}

ColumnPtr ColumnIndex::Selection::apply(const ColumnPtr & indexed_data) const
{
    return selection ? indexed_data->index(*selection, 0) : indexed_data;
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
