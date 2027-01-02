#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <Columns/IColumn_fwd.h>
#include <Core/SortCursor.h>
#include <Processors/Chunk.h>

#include <boost/smart_ptr/intrusive_ptr.hpp>

namespace DB::detail
{

class SharedChunkAllocator;

/// Allows you refer to the row in the block and hold the block ownership,
///  and thus avoid creating a temporary row object.
/// Do not use std::shared_ptr, since there is no need for a place for `weak_count` and `deleter`;
///  does not use Poco::SharedPtr, since you need to allocate a block and `refcount` in one piece;
///  does not use Poco::AutoPtr, since it does not have a `move` constructor and there are extra checks for nullptr;
/// The reference counter is not atomic, since it is used from one thread.
struct SharedChunk : Chunk
{
    ColumnRawPtrs all_columns;
    ColumnRawPtrs sort_columns;
    /// The `SortCursorImpl::sort_value_columns` of `sort_columns`.
    VectorWithMemoryTracking<SortCursorImpl::SortValueColumn> sort_value_columns;

    /// Used in ReplacingSortedAlgorithm when using skipping final
    MutableColumnPtr replace_final_selection;

    using Chunk::Chunk;
    using Chunk::operator=;

private:
    int refcount = 0;
    size_t position = 0;
    SharedChunkAllocator * allocator = nullptr;

    friend class SharedChunkAllocator;
    friend void intrusive_ptr_add_ref(SharedChunk * ptr);
    friend void intrusive_ptr_release(SharedChunk * ptr);
};

using SharedChunkPtr = boost::intrusive_ptr<detail::SharedChunk>;

/// Custom allocator for shared chunk.
/// It helps to avoid explicit new/delete calls if we know maximum required capacity.
/// Thanks to that, SharedChunk does not own any memory.
/// It improves leaks detection, because memory is allocated only once in constructor.
class SharedChunkAllocator
{
public:
    explicit SharedChunkAllocator(size_t max_chunks)
    {
        if (max_chunks == 0)
            max_chunks = 1;

        chunks.resize(max_chunks);
        free_chunks.reserve(max_chunks);

        for (size_t i = 0; i < max_chunks; ++i)
            free_chunks.push_back(i);
    }

    SharedChunkPtr alloc(Chunk & chunk);

    ~SharedChunkAllocator();

private:
    VectorWithMemoryTracking<SharedChunk> chunks;
    VectorWithMemoryTracking<size_t> free_chunks;

    void release(SharedChunk * ptr) noexcept;

    friend void intrusive_ptr_release(SharedChunk * ptr);
};

inline void intrusive_ptr_add_ref(SharedChunk * ptr)
{
    ++ptr->refcount;
}

inline void intrusive_ptr_release(SharedChunk * ptr)
{
    --ptr->refcount;
    if (0 == ptr->refcount)
        ptr->allocator->release(ptr);
}

/// This class represents a row in a chunk.
struct RowRef
{
    const IColumn ** sort_columns = nullptr; /// Point to sort_columns from SortCursor.
    size_t num_columns = 0;
    const SortCursorImpl::SortValueColumn * sort_values = nullptr; /// Point to sort_value_columns from SortCursor or last_chunk_sort_value_columns.
    size_t num_values = 0;
    UInt64 row_num = 0;

    UInt64 source_stream_index = 0;

    [[nodiscard]] bool empty() const { return sort_columns == nullptr; }
    void reset() { sort_columns = nullptr; }

    void set(SortCursor & cursor);

    static bool checkEquals(size_t size, const IColumn ** lhs, size_t lhs_row, const IColumn ** rhs, size_t rhs_row);

    using SortValueColumn = SortCursorImpl::SortValueColumn;

    /// The same as `checkEquals` for the values of the sort columns.
    [[nodiscard]] static ALWAYS_INLINE bool
    sortValuesEqual(const SortValueColumn & lhs, size_t lhs_row, const SortValueColumn & rhs, size_t rhs_row)
    {
        if (!lhs.null_map)
        {
            if (lhs.values_type == TypeIndex::UInt64 && rhs.values_type == TypeIndex::UInt64)
                return static_cast<const UInt64 *>(lhs.values)[lhs_row] == static_cast<const UInt64 *>(rhs.values)[rhs_row];
            if (lhs.values_type == TypeIndex::UInt32 && rhs.values_type == TypeIndex::UInt32)
                return SortCursorImpl::sortValueAt<UInt32>(lhs, lhs_row) == SortCursorImpl::sortValueAt<UInt32>(rhs, rhs_row);
            if (lhs.values_type == TypeIndex::UUID && rhs.values_type == TypeIndex::UUID)
                return SortCursorImpl::sortValueAt<UUID>(lhs, lhs_row) == SortCursorImpl::sortValueAt<UUID>(rhs, rhs_row);
            if (lhs.values_type == TypeIndex::String && rhs.values_type == TypeIndex::String)
                return SortCursorImpl::stringValuesEqual(lhs, lhs_row, rhs, rhs_row);
            if (!lhs.values)
                return lhs.column->compareAt(lhs_row, rhs_row, *rhs.column, 1) == 0;
        }

        return sortValuesEqualGeneric(lhs, lhs_row, rhs, rhs_row);
    }

    [[nodiscard]] static bool sortValuesEqualGeneric(const SortValueColumn & lhs, size_t lhs_row, const SortValueColumn & rhs, size_t rhs_row);

    [[nodiscard]] static ALWAYS_INLINE bool
    checkEquals(size_t size, const SortValueColumn * lhs, size_t lhs_row, const SortValueColumn * rhs, size_t rhs_row)
    {
        for (size_t col_number = 0; col_number < size; ++col_number)
        {
            if (!sortValuesEqual(lhs[col_number], lhs_row, rhs[col_number], rhs_row))
                return false;
        }

        return true;
    }

    [[nodiscard]] static ALWAYS_INLINE size_t checkEqualsFirstNonEqual(
        size_t size, size_t offset, const SortValueColumn * lhs, size_t lhs_row, const SortValueColumn * rhs, size_t rhs_row)
    {
        if (size > 0 && !sortValuesEqual(lhs[offset], lhs_row, rhs[offset], rhs_row))
            return offset;

        for (size_t col_number = 0; col_number < size; ++col_number)
        {
            if (col_number == offset)
                continue;

            if (!sortValuesEqual(lhs[col_number], lhs_row, rhs[col_number], rhs_row))
                return col_number;
        }

        return size;
    }

    [[nodiscard]] ALWAYS_INLINE size_t firstNonEqualSortValueWith(size_t offset, const RowRef & other) const
    {
        chassert(num_values == other.num_values);
        return checkEqualsFirstNonEqual(num_values, offset, sort_values, row_num, other.sort_values, other.row_num);
    }

    [[nodiscard]] bool hasEqualSortColumnsWith(const RowRef & other) const
    {
        return checkEquals(num_columns, sort_columns, row_num, other.sort_columns, other.row_num);
    }
};

/// This class also represents a row in a chunk.
/// RowRefWithOwnedChunk hold shared pointer to this chunk, possibly extending its life time.
/// It is needed, for example, in CollapsingTransform, where we need to store first negative row for current sort key.
/// We do not copy data itself, because it may be potentially changed for each row. Performance for `set` is important.
struct RowRefWithOwnedChunk
{
    detail::SharedChunkPtr owned_chunk = nullptr;

    ColumnRawPtrs * all_columns = nullptr;
    ColumnRawPtrs * sort_columns = nullptr;
    UInt64 row_num = 0;

    const SortCursorImpl * current_cursor = nullptr;

    UInt64 source_stream_index = 0;

    void swap(RowRefWithOwnedChunk & other) /// NOLINT(performance-noexcept-swap)
    {
        owned_chunk.swap(other.owned_chunk);
        std::swap(all_columns, other.all_columns);
        std::swap(sort_columns, other.sort_columns);
        std::swap(row_num, other.row_num);
        std::swap(current_cursor, other.current_cursor);
        std::swap(source_stream_index, other.source_stream_index);
    }

    [[nodiscard]] bool empty() const { return owned_chunk == nullptr; }

    void clear()
    {
        owned_chunk.reset();
        all_columns = nullptr;
        sort_columns = nullptr;
        row_num = 0;
        current_cursor = nullptr;
        source_stream_index = 0;
    }

    void set(SortCursor & cursor, const SharedChunkPtr & chunk)
    {
        if (owned_chunk != chunk)
            owned_chunk = chunk;
        row_num = cursor.impl->getRow();
        all_columns = &owned_chunk->all_columns;
        sort_columns = &owned_chunk->sort_columns;
        current_cursor = cursor.impl;
        source_stream_index = cursor.impl->order;
    }

    [[nodiscard]] bool hasEqualSortColumnsWith(const RowRefWithOwnedChunk & other) const
    {
        const auto & values = owned_chunk->sort_value_columns;
        return RowRef::checkEquals(values.size(), values.data(), row_num, other.owned_chunk->sort_value_columns.data(), other.row_num);
    }
};

}
