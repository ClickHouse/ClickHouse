#pragma once

#include <Functions/TensorEngine.h>

#if USE_TENSOR_ENGINE

#include <Columns/ColumnConst.h>
#include <Columns/ColumnFixedArray.h>
#include <Columns/ColumnReplicated.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>


namespace DB
{

/// The tensors of a `FixedArray` argument. Its elements are contiguous and row-major, so the batches refer to the data of the column.
struct TensorArgument
{
    TensorLayoutPtr layout;
    /// The elements of all rows.
    std::string_view data;
    bool is_constant = false;
    /// If not null, the row `i` is the tensor number `indexes->getIndexAt(i)`.
    const ColumnIndex * indexes = nullptr;

    TensorArgument(const IColumn & column, TensorLayoutPtr layout_)
        : layout(std::move(layout_))
    {
        const IColumn * nested = &column;
        if (const auto * column_const = checkAndGetColumn<ColumnConst>(&column))
        {
            nested = &column_const->getDataColumn();
            is_constant = true;
        }
        else if (const auto * column_replicated = typeid_cast<const ColumnReplicated *>(&column))
        {
            nested = column_replicated->getNestedColumn().get();
            indexes = &column_replicated->getIndexes();
        }
        for (size_t i = 0; i < layout->getRank(); ++i)
            nested = &assert_cast<const ColumnFixedArray &>(*nested).getData();
        data = nested->getRawData();
    }

    /// The end of the range of rows starting from `begin` that can be one batch.
    size_t findRangeEnd(size_t begin, size_t rows) const
    {
        if (!indexes)
            return rows;
        const size_t index = indexes->getIndexAt(begin);
        size_t end = begin + 1;
        while (end < rows && indexes->getIndexAt(end) == index)
            ++end;
        return end;
    }

    te_batch makeBatch(size_t begin, size_t end) const
    {
        const bool is_one_tensor = is_constant || indexes;
        const size_t value_bytes = layout->value_bytes;
        size_t first = 0;
        if (indexes)
            first = indexes->getIndexAt(begin);
        else if (!is_constant)
            first = begin;
        return {
            .descriptor = TensorEngine::makeDescriptor(*layout),
            .data = data.data() + first * value_bytes,
            .byte_len = (is_one_tensor ? 1 : end - begin) * value_bytes,
            .rows = end - begin,
            .is_constant = is_one_tensor,
            .cache_key = nullptr};
    }
};

}

#endif
