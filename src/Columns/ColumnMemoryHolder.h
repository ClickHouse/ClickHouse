#pragma once

#include <Columns/IColumn.h>
#include <Common/PODArray.h>


namespace DB
{

/// Keeps a column alive for the arrays of other columns that refer to its memory, see `IColumn::slice`.
class ColumnMemoryHolder final : public IBorrowedMemoryHolder
{
public:
    explicit ColumnMemoryHolder(ColumnPtr column_) : column(std::move(column_)) {}

private:
    ColumnPtr column;
};

/** For `IColumn::sliceImpl`: makes the array `to` refer to the elements [start, start + length) of `from` without copying them.
  * `from` is an array of the column `owner` or of a column that is a part of it, and `to` keeps `owner` alive.
  * If `from` refers to memory that it does not own itself, `to` refers to the owner of that memory directly,
  *  so a slice of a slice does not keep the intermediate column alive.
  */
template <typename Array>
void borrowRangeOfColumnArray(Array & to, const Array & from, size_t start, size_t length, const IColumn & owner)
{
    chassert(start <= from.size() && length <= from.size() - start);

    if (!length)
        return;

    BorrowedMemoryHolderPtr holder = from.getBorrowedMemoryHolder();
    if (!holder)
        holder = new ColumnMemoryHolder(owner.getPtr());

    to.borrow(from.data() + start, length, std::move(holder));
}

}
