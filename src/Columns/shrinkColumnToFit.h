#pragma once

#include <Columns/IColumn.h>

namespace DB
{

/// Shrinks a column when the unused capacity meets the caller's thresholds.
/// A uniquely owned `ColumnReplicated` can still share its dictionary with the next block.
/// `IColumn::mutate` would copy that dictionary, or the shared value of a `ColumnConst`,
/// even though `shrinkToFit` does nothing for either wrapper.
inline void shrinkColumnToFit(ColumnPtr & column, size_t min_waste_bytes = 0, double min_waste_ratio = 1.0)
{
    if (column->isConst() || column->isReplicated())
        return;

    if (min_waste_bytes || min_waste_ratio > 1.0)
    {
        const size_t used = column->byteSize();
        const size_t allocated = column->allocatedBytes();
        if (allocated <= used || allocated - used < min_waste_bytes)
            return;
        if (min_waste_ratio > 1.0 && static_cast<double>(allocated) <= static_cast<double>(used) * min_waste_ratio)
            return;
    }

    auto mutable_column = IColumn::mutate(std::move(column));
    mutable_column->shrinkToFit();
    column = std::move(mutable_column);
}

}
