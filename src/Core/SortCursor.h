#pragma once

#include <span>
#include <vector>
#include <algorithm>

#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVector.h>
#include <Columns/IColumn.h>
#include <Columns/findEqualRangeEndAssumeSorted.h>
#include <base/unaligned.h>
#include <Core/ColumnNumbers.h>
#include <Core/CompareHelper.h>
#include <Core/SortDescription.h>
#include <Core/TypeId.h>
#include <Common/assert_cast.h>
#include <Common/Concepts.h>
#include <Common/VectorWithMemoryTracking.h>

#include "config.h"

#if USE_EMBEDDED_COMPILER
#include <Interpreters/JIT/compileFunction.h>
#endif

namespace DB
{

class Block;
using IColumnPermutation = PaddedPODArray<size_t>;

/** Cursor allows to compare rows in different blocks (and parts).
  * Cursor moves inside single block.
  * It is used in priority queue.
  */
struct SortCursorImpl
{
    ColumnRawPtrs sort_columns;

    /// Per sort column: the nested column and null map of a `ColumnNullable`, otherwise the column itself and nullptr.
    struct SortValueColumn
    {
        const IColumn * column = nullptr;
        const UInt8 * null_map = nullptr;

        /// `values_type` selects how to compare rows using `values`.
        /// - `ColumnVector` exposes its data and type for integers up to 64 bits, `Float32` and `Float64`.
        /// - `Decimal32`, `Decimal64`, `DateTime64`, `Time64` and `IPv4` use integers of the same width
        ///   because integer comparisons preserve their order at a fixed scale.
        /// - `ColumnString` exposes characters as `TypeIndex::String` and offsets in `string_offsets`.
        /// - `ColumnLowCardinality` exposes its indexes as `TypeIndex::LowCardinality`.
        /// - `ColumnReplicated` exposes its indexes and, for plain strings, the stored values.
        /// - Other columns use `nullptr` and `TypeIndex::Nothing`.
        const void * values = nullptr;
        TypeIndex values_type = TypeIndex::Nothing;
        const IColumn::Offset * string_offsets = nullptr;

        /// `index_size` is the width in bytes of each index in `values`. Only `ColumnLowCardinality`
        /// also stores the dictionary without its null map and indicates whether index zero denotes `NULL`.
        UInt8 index_size = 0;
        bool dictionary_has_null = false;
        const IColumn * dictionary_values = nullptr;
        const ColumnString * replicated_strings = nullptr;
    };
    VectorWithMemoryTracking<SortValueColumn> sort_value_columns;

    /// The value at `pos` of `values`, read as `T` from the bytes of the column, whose elements may be of a type that
    /// stores a `T` (such as `Decimal32` for `Int32`).
    template <typename T>
    [[nodiscard]] static ALWAYS_INLINE T sortValueAt(const SortValueColumn & values, size_t pos)
    {
        return unalignedLoad<T>(static_cast<const char *>(values.values) + pos * sizeof(T));
    }

    template <typename T>
    [[nodiscard]] static ALWAYS_INLINE int compareValuesOfType(
        const SortValueColumn & lhs, size_t lhs_pos, const SortValueColumn & rhs, size_t rhs_pos, int nan_direction_hint)
    {
        return CompareHelper<T>::compare(sortValueAt<T>(lhs, lhs_pos), sortValueAt<T>(rhs, rhs_pos), nan_direction_hint);
    }

    /// The result of `compareAt` of the columns of `lhs` and `rhs`, which have the same position in the sort description.
    [[nodiscard]] static ALWAYS_INLINE int compareSortValues(
        const SortValueColumn & lhs, size_t lhs_pos, const SortValueColumn & rhs, size_t rhs_pos, int nan_direction_hint)
    {
        if (lhs.values_type == rhs.values_type)
        {
            if (lhs.values_type == TypeIndex::UInt64)
                return compareValuesOfType<UInt64>(lhs, lhs_pos, rhs, rhs_pos, nan_direction_hint);

            switch (lhs.values_type)
            {
                case TypeIndex::LowCardinality:
                    return compareLowCardinalityValues(lhs, lhs_pos, rhs, rhs_pos, nan_direction_hint);
                case TypeIndex::String:
                    return compareStringValues(lhs, lhs_pos, rhs, rhs_pos);
                case TypeIndex::UInt8: return compareValuesOfType<UInt8>(lhs, lhs_pos, rhs, rhs_pos, nan_direction_hint);
                case TypeIndex::UInt16: return compareValuesOfType<UInt16>(lhs, lhs_pos, rhs, rhs_pos, nan_direction_hint);
                case TypeIndex::UInt32: return compareValuesOfType<UInt32>(lhs, lhs_pos, rhs, rhs_pos, nan_direction_hint);
                case TypeIndex::Int8: return compareValuesOfType<Int8>(lhs, lhs_pos, rhs, rhs_pos, nan_direction_hint);
                case TypeIndex::Int16: return compareValuesOfType<Int16>(lhs, lhs_pos, rhs, rhs_pos, nan_direction_hint);
                case TypeIndex::Int32: return compareValuesOfType<Int32>(lhs, lhs_pos, rhs, rhs_pos, nan_direction_hint);
                case TypeIndex::Int64: return compareValuesOfType<Int64>(lhs, lhs_pos, rhs, rhs_pos, nan_direction_hint);
                case TypeIndex::Float32: return compareValuesOfType<Float32>(lhs, lhs_pos, rhs, rhs_pos, nan_direction_hint);
                case TypeIndex::Float64: return compareValuesOfType<Float64>(lhs, lhs_pos, rhs, rhs_pos, nan_direction_hint);
                default: break;
            }
        }
        if (lhs.replicated_strings && rhs.replicated_strings)
            return compareReplicatedStrings(lhs, lhs_pos, rhs, rhs_pos);
        return lhs.column->compareAt(lhs_pos, rhs_pos, *rhs.column, nan_direction_hint);
    }

    /// Whether `compareAt` of the sort columns of `lhs` and `rhs` with `nan_direction_hint = 1` returns 0.
    [[nodiscard]] static ALWAYS_INLINE bool sortValuesEqual(const SortValueColumn & lhs, size_t lhs_pos, const SortValueColumn & rhs, size_t rhs_pos)
    {
        chassert(!lhs.null_map == !rhs.null_map);
        if (lhs.null_map)
        {
            const bool lhs_is_null = lhs.null_map[lhs_pos];
            const bool rhs_is_null = rhs.null_map[rhs_pos];
            if (lhs_is_null || rhs_is_null)
                return lhs_is_null && rhs_is_null;
        }

        if (lhs.values_type == TypeIndex::String && rhs.values_type == TypeIndex::String)
            return stringValuesEqual(lhs, lhs_pos, rhs, rhs_pos);

        return compareSortValues(lhs, lhs_pos, rhs, rhs_pos, /* nan_direction_hint = */ 1) == 0;
    }

    [[nodiscard]] static ALWAYS_INLINE size_t indexAt(const SortValueColumn & values, size_t pos)
    {
        switch (values.index_size)
        {
            case sizeof(UInt8): return static_cast<const UInt8 *>(values.values)[pos];
            case sizeof(UInt16): return static_cast<const UInt16 *>(values.values)[pos];
            case sizeof(UInt32): return static_cast<const UInt32 *>(values.values)[pos];
            case sizeof(UInt64): return static_cast<const UInt64 *>(values.values)[pos];
            default: UNREACHABLE();
        }
    }

    /// Compare the stored strings directly. Each cursor has its own indexes and values.
    [[nodiscard]] static ALWAYS_INLINE int compareReplicatedStrings(
        const SortValueColumn & lhs, size_t lhs_pos, const SortValueColumn & rhs, size_t rhs_pos)
    {
        return lhs.replicated_strings->compareAt(indexAt(lhs, lhs_pos), indexAt(rhs, rhs_pos), *rhs.replicated_strings, 1);
    }

    /// As `ColumnString::compareAt`.
    [[nodiscard]] static ALWAYS_INLINE int compareStringValues(const SortValueColumn & lhs, size_t lhs_pos, const SortValueColumn & rhs, size_t rhs_pos)
    {
        const size_t lhs_begin = lhs.string_offsets[static_cast<ssize_t>(lhs_pos) - 1];
        const size_t rhs_begin = rhs.string_offsets[static_cast<ssize_t>(rhs_pos) - 1];
        return memcmpSmallAllowOverflow15(
            static_cast<const UInt8 *>(lhs.values) + lhs_begin, lhs.string_offsets[lhs_pos] - lhs_begin,
            static_cast<const UInt8 *>(rhs.values) + rhs_begin, rhs.string_offsets[rhs_pos] - rhs_begin);
    }

    /// Whether `compareStringValues` returns 0.
    [[nodiscard]] static ALWAYS_INLINE bool stringValuesEqual(const SortValueColumn & lhs, size_t lhs_pos, const SortValueColumn & rhs, size_t rhs_pos)
    {
        const size_t lhs_begin = lhs.string_offsets[static_cast<ssize_t>(lhs_pos) - 1];
        const size_t rhs_begin = rhs.string_offsets[static_cast<ssize_t>(rhs_pos) - 1];
        return memequalSmallAllowOverflow15(
            static_cast<const UInt8 *>(lhs.values) + lhs_begin, lhs.string_offsets[lhs_pos] - lhs_begin,
            static_cast<const UInt8 *>(rhs.values) + rhs_begin, rhs.string_offsets[rhs_pos] - rhs_begin);
    }

    /// As `ColumnLowCardinality::compareAt`.
    [[nodiscard]] static ALWAYS_INLINE int compareLowCardinalityValues(
        const SortValueColumn & lhs, size_t lhs_pos, const SortValueColumn & rhs, size_t rhs_pos, int nan_direction_hint)
    {
        const size_t lhs_index = indexAt(lhs, lhs_pos);
        const size_t rhs_index = indexAt(rhs, rhs_pos);
        if (lhs.dictionary_values == rhs.dictionary_values && lhs_index == rhs_index)
            return 0;

        if (lhs.dictionary_has_null)
        {
            const bool lhs_is_null = lhs_index == 0;
            const bool rhs_is_null = rhs_index == 0;
            if (lhs_is_null || rhs_is_null)
            {
                if (lhs_is_null && rhs_is_null)
                    return 0;
                return lhs_is_null ? nan_direction_hint : -nan_direction_hint;
            }
        }

        return lhs.dictionary_values->compareAt(lhs_index, rhs_index, *rhs.dictionary_values, nan_direction_hint);
    }

    ColumnRawPtrs all_columns;
    SortDescription desc;
    size_t sort_columns_size = 0;
    size_t rows = 0;

    /** Determines order if comparing columns are equal.
      * Order is determined by number of cursor.
      *
      * Cursor number (always?) equals to number of merging part.
      * Therefore this field can be used to determine part number of current row (see ColumnGathererStream).
      */
    size_t order = 0;

    using NeedCollationFlags = VectorWithMemoryTracking<UInt8>;

    /** Should we use Collator to sort a column? */
    NeedCollationFlags need_collation;

    /** Is there at least one column with Collator. */
    bool has_collation = false;

    /** We could use SortCursorImpl in case when columns aren't sorted
      *  but we have their sorted permutation
      */
    IColumnPermutation * permutation = nullptr;

#if USE_EMBEDDED_COMPILER
    VectorWithMemoryTracking<ColumnData> raw_sort_columns_data;
#endif

    SortCursorImpl() = default;

    SortCursorImpl(const Block & block, const SortDescription & desc_, size_t order_ = 0, IColumnPermutation * perm = nullptr)
        : desc(desc_), sort_columns_size(desc.size()), order(order_), need_collation(desc.size())
    {
        reset(block, perm);
    }

    SortCursorImpl(
        const Block & header,
        const Columns & columns,
        size_t num_rows,
        const SortDescription & desc_,
        size_t order_ = 0,
        IColumnPermutation * perm = nullptr)
        : desc(desc_), sort_columns_size(desc.size()), order(order_), need_collation(desc.size())
    {
        reset(columns, header, num_rows, perm);
    }

    [[nodiscard]] bool empty() const { return rows == 0; }

    /// Set the cursor to the beginning of the new block.
    void reset(const Block & block, IColumnPermutation * perm = nullptr);

    /// Set the cursor to the beginning of the new block.
    void reset(const Columns & columns, const Block & block, UInt64 num_rows, IColumnPermutation * perm = nullptr);

    [[nodiscard]] size_t getRow() const
    {
        if (permutation)
            return (*permutation)[pos];
        return pos;
    }

    /// We need a possibility to change pos (see MergeJoin).
    size_t & getPosRef() { return pos; }
    [[nodiscard]] size_t getPos() const { return pos; }

    [[nodiscard]] bool isFirst() const { return pos == 0; }
    [[nodiscard]] bool isLast() const { return pos + 1 >= rows; }
    [[nodiscard]] bool isLast(size_t size) const { return pos + size >= rows; }
    [[nodiscard]] bool isValid() const { return pos < rows; }

    void next() { ++pos; }
    void next(size_t size) { pos += size; }

    [[nodiscard]] size_t getSize() const { return rows; }
    [[nodiscard]] size_t rowsLeft() const { return rows - pos; }

/// Prevent using pos instead of getRow()
private:
    size_t pos = 0;
};

using SortCursorImpls = VectorWithMemoryTracking<SortCursorImpl>;


/// For easy copying.
template <typename Derived>
struct SortCursorHelper
{
    SortCursorImpl * impl;

    [[nodiscard]] const Derived & derived() const { return static_cast<const Derived &>(*this); }

    explicit SortCursorHelper(SortCursorImpl * impl_) : impl(impl_) {}
    SortCursorImpl * operator-> () { return impl; }
    const SortCursorImpl * operator-> () const { return impl; }

    [[nodiscard]] bool ALWAYS_INLINE greater(const SortCursorHelper & rhs) const
    {
        return derived().greaterAt(rhs.derived(), impl->getRow(), rhs.impl->getRow());
    }

    [[nodiscard]] bool ALWAYS_INLINE greaterWithOffset(const SortCursorHelper & rhs, size_t lhs_offset, size_t rhs_offset) const
    {
        return derived().greaterAt(rhs.derived(), impl->getRow() + lhs_offset, rhs.impl->getRow() + rhs_offset);
    }

    /// Inverted so that the priority queue elements are removed in ascending order.
    bool ALWAYS_INLINE operator< (const SortCursorHelper & rhs) const
    {
        return derived().greater(rhs.derived());
    }

    /// Checks that all rows in the current block of this cursor are less than or equal to all the rows of the current block of another cursor.
    [[nodiscard]] bool ALWAYS_INLINE totallyLessOrEquals(const SortCursorHelper & rhs) const
    {
        if (impl->rows == 0 || rhs.impl->rows == 0)
            return false;

        /// The last row of this cursor is no larger than the first row of the another cursor.
        return !derived().greaterAt(rhs.derived(), impl->rows - 1, 0);
    }

    [[nodiscard]] bool ALWAYS_INLINE totallyLess(const SortCursorHelper & rhs) const
    {
        if (impl->rows == 0 || rhs.impl->rows == 0)
            return false;

        /// The last row of this cursor is less than the first row of the another cursor.
        return rhs.derived().template greaterAt<false>(derived(), 0, impl->rows - 1);
    }
};


struct SortCursor : SortCursorHelper<SortCursor>
{
    using SortCursorHelper<SortCursor>::SortCursorHelper;

    /// The specified row of this cursor is greater than the specified row of another cursor.
    template <bool consider_order = true>
    [[nodiscard]] bool ALWAYS_INLINE greaterAt(const SortCursor & rhs, size_t lhs_pos, size_t rhs_pos) const
    {
#if USE_EMBEDDED_COMPILER
        if (impl->desc.compiled_sort_description && rhs.impl->desc.compiled_sort_description)
        {
            chassert(impl->raw_sort_columns_data.size() == rhs.impl->raw_sort_columns_data.size());

            auto sort_description_func_typed = reinterpret_cast<JITSortDescriptionFunc>(impl->desc.compiled_sort_description);
            /// JIT-compiled functions lack the type metadata prologue that UBSan's
            /// -fsanitize=function expects before every indirect call. When the JIT
            /// code sits at a page boundary the pre-call read hits unmapped memory.
            /// NOLINTNEXTLINE(bugprone-signed-char-misuse,cert-str34-c) -- JIT comparator returns -1/0/1, sign is meaningful
            int res = callJITFunction(sort_description_func_typed, lhs_pos, rhs_pos, impl->raw_sort_columns_data.data(), rhs.impl->raw_sort_columns_data.data());

            if (res > 0)
                return true;
            if (res < 0)
                return false;

            if constexpr (consider_order)
                return impl->order > rhs.impl->order;
            else
                return false;
        }
#endif

        for (size_t i = 0; i < impl->sort_columns_size; ++i)
        {
            const auto & desc = impl->desc[i];
            const auto & lhs_values = impl->sort_value_columns[i];
            const auto & rhs_values = rhs.impl->sort_value_columns[i];
            chassert(!lhs_values.null_map == !rhs_values.null_map);

            int res = 0;
            if (lhs_values.null_map && unlikely(lhs_values.null_map[lhs_pos] || rhs_values.null_map[rhs_pos]))
            {
                bool lhs_is_null = lhs_values.null_map[lhs_pos];
                bool rhs_is_null = rhs_values.null_map[rhs_pos];
                res = (lhs_is_null && rhs_is_null) ? 0 : (lhs_is_null ? desc.nulls_direction : -desc.nulls_direction);
            }
            else
                res = SortCursorImpl::compareSortValues(lhs_values, lhs_pos, rhs_values, rhs_pos, desc.nulls_direction);

            res *= desc.direction;
            if (res > 0)
                return true;
            if (res < 0)
                return false;
        }

        if constexpr (consider_order)
            return impl->order > rhs.impl->order;
        else
            return false;
    }
};


/// For the case with a single column and when there is no order between different cursors.
struct SimpleSortCursor : SortCursorHelper<SimpleSortCursor>
{
    using SortCursorHelper<SimpleSortCursor>::SortCursorHelper;

    /// Equal indexes imply equal keys only within one source. An outer null map can distinguish
    /// two rows with the same index, and a permutation can change which rows are adjacent.
    [[nodiscard]] bool ALWAYS_INLINE repeatsPreviousIndex(size_t offset) const
    {
        chassert(offset > 0 && offset < impl->rowsLeft());
        const auto & key = impl->sort_value_columns.front();
        if (!key.index_size || key.null_map || impl->permutation)
            return false;

        const size_t row = impl->getPos() + offset;
        return SortCursorImpl::indexAt(key, row) == SortCursorImpl::indexAt(key, row - 1);
    }

    template <bool consider_order = true>
    [[nodiscard]] bool ALWAYS_INLINE greaterAt(const SimpleSortCursor & rhs, size_t lhs_pos, size_t rhs_pos) const
    {
        int res = 0;

#if USE_EMBEDDED_COMPILER
        if (impl->desc.compiled_sort_description && rhs.impl->desc.compiled_sort_description)
        {
            chassert(impl->raw_sort_columns_data.size() == rhs.impl->raw_sort_columns_data.size());

            auto sort_description_func_typed = reinterpret_cast<JITSortDescriptionFunc>(impl->desc.compiled_sort_description);
            res = callJITFunction(sort_description_func_typed, lhs_pos, rhs_pos, impl->raw_sort_columns_data.data(), rhs.impl->raw_sort_columns_data.data()); // NOLINT(bugprone-signed-char-misuse,cert-str34-c)
        }
        else
#endif
        {
            const auto & desc = impl->desc[0];
            const auto & lhs_key = impl->sort_value_columns.front();
            const auto & rhs_key = rhs.impl->sort_value_columns.front();
            if (lhs_key.replicated_strings && rhs_key.replicated_strings)
                res = desc.direction * SortCursorImpl::compareReplicatedStrings(lhs_key, lhs_pos, rhs_key, rhs_pos);
            else
                res = desc.direction * impl->sort_columns[0]->compareAt(lhs_pos, rhs_pos, *rhs.impl->sort_columns[0], desc.nulls_direction);
        }

        if constexpr (consider_order)
            return res ? res > 0 : impl->order > rhs.impl->order;
        else
            return res > 0;
    }
};

/// The type of the values that `makeSortValueColumn` exposes in `SortCursorImpl::SortValueColumn::values` for a column of
/// type `ColumnType`, `void` if it does not expose them.
template <typename ColumnType>
struct SortValuesOf
{
    using Type = void;
};

template <is_any_of<UInt8, UInt16, UInt32, UInt64, Int8, Int16, Int32, Int64, Float32, Float64> T>
struct SortValuesOf<ColumnVector<T>>
{
    using Type = T;
};

/// As `ColumnType::compareAt` of the columns of `lhs` and `rhs`.
template <typename ColumnType>
[[nodiscard]] ALWAYS_INLINE int compareSingleSortValues(
    const SortCursorImpl::SortValueColumn & lhs, size_t lhs_pos, const SortCursorImpl::SortValueColumn & rhs, size_t rhs_pos, int nan_direction_hint)
{
    using T = typename SortValuesOf<ColumnType>::Type;
    if constexpr (std::is_void_v<T>)
    {
        const auto & lhs_column = assert_cast<const ColumnType &>(*lhs.column);
        const auto & rhs_column = assert_cast<const ColumnType &>(*rhs.column);
        return lhs_column.compareAt(lhs_pos, rhs_pos, rhs_column, nan_direction_hint);
    }
    else
    {
        chassert(lhs.values_type == TypeToTypeIndex<T> && rhs.values_type == TypeToTypeIndex<T>);
        return CompareHelper<T>::compare(
            SortCursorImpl::sortValueAt<T>(lhs, lhs_pos), SortCursorImpl::sortValueAt<T>(rhs, rhs_pos), nan_direction_hint);
    }
}

template <typename ColumnType>
struct SpecializedSingleColumnSortCursor : SortCursorHelper<SpecializedSingleColumnSortCursor<ColumnType>>
{
    using SortCursorHelper<SpecializedSingleColumnSortCursor>::SortCursorHelper;

    template <bool consider_order = true>
    [[nodiscard]] bool ALWAYS_INLINE greaterAt(const SortCursorHelper<SpecializedSingleColumnSortCursor> & rhs, size_t lhs_pos, size_t rhs_pos) const
    {
        auto & this_impl = this->impl;

        chassert(this_impl->sort_value_columns.size() == 1);
        chassert(rhs.impl->sort_value_columns.size() == 1);

        const auto & desc = this->impl->desc[0];

        int res = desc.direction
            * compareSingleSortValues<ColumnType>(
                this_impl->sort_value_columns[0], lhs_pos, rhs.impl->sort_value_columns[0], rhs_pos, desc.nulls_direction);

        if constexpr (consider_order)
            return res ? res > 0 : this_impl->order > rhs.impl->order;
        else
            return res > 0;
    }
};

/// Caches the key of the current row; the sorting queue refreshes it after every move of the cursor.
template <typename ColumnType>
struct SpecializedSingleColumnCachedKeySortCursor : SortCursorHelper<SpecializedSingleColumnCachedKeySortCursor<ColumnType>>
{
    using Base = SortCursorHelper<SpecializedSingleColumnCachedKeySortCursor<ColumnType>>;
    using Value = typename SortValuesOf<ColumnType>::Type;
    using Key = std::make_unsigned_t<Value>;
    static constexpr bool is_signed = std::is_signed_v<Value>;

    const char * values = nullptr;
    /// The value of the current row mapped so that unsigned comparison gives the sort order.
    Key key = 0;
    Key key_mask = 0;
    size_t order = 0;

    explicit SpecializedSingleColumnCachedKeySortCursor(SortCursorImpl * impl_) : Base(impl_)
    {
        chassert(impl_->sort_value_columns.size() == 1);
        const auto & sort_values = impl_->sort_value_columns[0];
        chassert(sort_values.values_type == TypeToTypeIndex<Value> && !sort_values.null_map);
        values = static_cast<const char *>(sort_values.values);
        Key sign_mask = is_signed ? static_cast<Key>(Key(1) << (sizeof(Key) * 8 - 1)) : Key(0);
        key_mask = impl_->desc[0].direction < 0 ? static_cast<Key>(~sign_mask) : sign_mask;
        order = impl_->order;
        refreshKey();
    }

    /// Must be called after every move of the cursor.
    void ALWAYS_INLINE refreshKey()
    {
        if (this->impl->isValid())
            key = keyAt(this->impl->getRow());
    }

    [[nodiscard]] Key ALWAYS_INLINE keyAt(size_t row) const
    {
        return static_cast<Key>(static_cast<Key>(unalignedLoad<Value>(values + row * sizeof(Value))) ^ key_mask);
    }

    [[nodiscard]] bool ALWAYS_INLINE greaterKeys(Key lhs_key, Key rhs_key, const SpecializedSingleColumnCachedKeySortCursor & rhs) const
    {
        return (lhs_key > rhs_key) | ((lhs_key == rhs_key) & (order > rhs.order));
    }

    [[nodiscard]] bool ALWAYS_INLINE greater(const SpecializedSingleColumnCachedKeySortCursor & rhs) const
    {
        chassert(!this->impl->isValid() || key == keyAt(this->impl->getRow()));
        chassert(!rhs.impl->isValid() || rhs.key == rhs.keyAt(rhs.impl->getRow()));
        return greaterKeys(key, rhs.key, rhs);
    }

    [[nodiscard]] bool ALWAYS_INLINE greaterWithOffset(const SpecializedSingleColumnCachedKeySortCursor & rhs, size_t lhs_offset, size_t rhs_offset) const
    {
        Key lhs_key = lhs_offset ? keyAt(this->impl->getRow() + lhs_offset) : key;
        Key rhs_key = rhs_offset ? rhs.keyAt(rhs.impl->getRow() + rhs_offset) : rhs.key;
        return greaterKeys(lhs_key, rhs_key, rhs);
    }

    template <bool consider_order = true>
    [[nodiscard]] bool ALWAYS_INLINE greaterAt(const Base & rhs_base, size_t lhs_pos, size_t rhs_pos) const
    {
        const auto & rhs = rhs_base.derived();
        Key lhs_key = keyAt(lhs_pos);
        Key rhs_key = rhs.keyAt(rhs_pos);
        if constexpr (consider_order)
            return greaterKeys(lhs_key, rhs_key, rhs);
        else
            return lhs_key > rhs_key;
    }

    /// Inverted so that the priority queue elements are removed in ascending order.
    bool ALWAYS_INLINE operator< (const SpecializedSingleColumnCachedKeySortCursor & rhs) const
    {
        return greater(rhs);
    }
};

/// The cursor for a single non-nullable sort column without a collation.
template <typename ColumnType>
using SingleColumnSortCursor = std::conditional_t<
    std::is_integral_v<typename SortValuesOf<ColumnType>::Type>,
    SpecializedSingleColumnCachedKeySortCursor<ColumnType>,
    SpecializedSingleColumnSortCursor<ColumnType>>;

template <typename ColumnType>
struct SpecializedSingleNullableColumnSortCursor : SortCursorHelper<SpecializedSingleNullableColumnSortCursor<ColumnType>>
{
    using SortCursorHelper<SpecializedSingleNullableColumnSortCursor>::SortCursorHelper;

    template <bool consider_order = true>
    [[nodiscard]] bool ALWAYS_INLINE greaterAt(const SortCursorHelper<SpecializedSingleNullableColumnSortCursor> & rhs, size_t lhs_pos, size_t rhs_pos) const
    {
        auto & this_impl = this->impl;

        chassert(this_impl->sort_value_columns.size() == 1);
        chassert(rhs.impl->sort_value_columns.size() == 1);

        /// The nested columns and the null maps of the `ColumnNullable` columns, which are zeros without a null map.
        const auto & lhs_values = this_impl->sort_value_columns[0];
        const auto & rhs_values = rhs.impl->sort_value_columns[0];
        chassert(lhs_values.null_map && rhs_values.null_map);

        const auto & desc = this->impl->desc[0];

        auto get_compare_result = [&]() -> int
        {
            bool lval_is_null = lhs_values.null_map[lhs_pos];
            bool rval_is_null = rhs_values.null_map[rhs_pos];

            if (unlikely(lval_is_null || rval_is_null))
            {
                if (lval_is_null && rval_is_null)
                    return 0;
                return lval_is_null ? desc.nulls_direction : -desc.nulls_direction;
            }

            return compareSingleSortValues<ColumnType>(lhs_values, lhs_pos, rhs_values, rhs_pos, desc.nulls_direction);
        };


        int res = desc.direction * get_compare_result();
        if constexpr (consider_order)
            return res ? res > 0 : this_impl->order > rhs.impl->order;
        else
            return res > 0;
    }
};


/// Separate comparator for locale-sensitive string comparisons
struct SortCursorWithCollation : SortCursorHelper<SortCursorWithCollation>
{
    using SortCursorHelper<SortCursorWithCollation>::SortCursorHelper;

    template <bool consider_order = true>
    [[nodiscard]] bool ALWAYS_INLINE greaterAt(const SortCursorWithCollation & rhs, size_t lhs_pos, size_t rhs_pos) const
    {
        for (size_t i = 0; i < impl->sort_columns_size; ++i)
        {
            const auto & desc = impl->desc[i];
            int direction = desc.direction;
            int nulls_direction = desc.nulls_direction;
            int res = 0;
            if (impl->need_collation[i])
                res = impl->sort_columns[i]->compareAtWithCollation(lhs_pos, rhs_pos, *(rhs.impl->sort_columns[i]), nulls_direction, *impl->desc[i].collator);
            else
                res = impl->sort_columns[i]->compareAt(lhs_pos, rhs_pos, *(rhs.impl->sort_columns[i]), nulls_direction);

            res *= direction;
            if (res > 0)
                return true;
            if (res < 0)
                return false;
        }
        if constexpr (consider_order)
            return impl->order > rhs.impl->order;
        else
            return false;
    }
};

enum class SortingQueueStrategy : uint8_t
{
    Default,
    Batch
};

enum class SortingQueueContainer : uint8_t
{
    /// Binary heap of cursors. The minimum cursor is identified in O(1) comparisons (it is at
    /// the front), reinsertion of the advanced front cursor costs up to 2 * log2(K) comparisons
    /// (only one comparison when the front cursor is still the minimum, which is the common
    /// case for clustered data).
    Heap,

    /// Sorted array of cursors. Reinsertion of the advanced front cursor costs one comparison
    /// when it is still the minimum and otherwise ceil(log2(K - 1)) further comparisons (a binary
    /// search among the other cursors) plus a shift of on average half of the array. The shifted
    /// elements are plain pointers, so the shift is cheap and this container
    /// wins when comparisons are expensive relative to the data structure maintenance: generic
    /// cursors compare through a virtual call per column (possibly over several columns),
    /// strings, or a collation. With too many cursors the shifts start to dominate, so above
    /// `max_array_container_size` cursors the implementation falls back to the heap behavior
    /// (a sorted array is a valid heap layout, which makes the switch free).
    Array
};

/// Comparisons through these cursors are expensive: a loop with a virtual call per column
/// (possibly over several columns), or a collation. For them the number of comparisons matters
/// more than the data structure maintenance costs, and the sorted array container performs
/// fewer of them than the heap (see `SortingQueueContainer`). Measured on 64-way merges of
/// non-clustered data: the multi-column cursor is 7-8% faster with the sorted array, while the
/// specialized single-column cursors (including strings, whose comparisons usually resolve
/// within the first bytes) are faster with the heap.
template <typename Cursor>
inline constexpr bool sort_cursor_compare_is_expensive = false;

template <> inline constexpr bool sort_cursor_compare_is_expensive<SortCursor> = true;
template <> inline constexpr bool sort_cursor_compare_is_expensive<SortCursorWithCollation> = true;

/// The runtime counterpart of `sort_cursor_compare_is_expensive` for code that always merges
/// through the generic `SortCursor` regardless of the sort description (the special merge
/// algorithms: Replacing/Summing/Aggregating/Collapsing/VersionedCollapsing/Graphite).
/// Mirrors the cursor selection in `SortQueueVariants`: a single-column description without
/// a collation would get a specialized cursor with a cheap comparator there, so such merges
/// should keep the heap container even though the cursor type says otherwise.
inline bool sortDescriptionCompareIsExpensive(const SortDescription & description)
{
    if (description.size() > 1)
        return true;

    for (const auto & column_description : description)
        if (column_description.collator)
            return true;

    return false;
}

/// Allows to fetch data from multiple sort cursors in sorted order (merging sorted data streams).
template <typename Cursor, SortingQueueStrategy strategy, SortingQueueContainer container = SortingQueueContainer::Heap>
class SortingQueueImpl
{
public:
    SortingQueueImpl() = default;

    /// `enable_array_container` allows to keep the heap behavior at runtime when the actual
    /// comparator is known to be cheap even though the cursor type is marked expensive (e.g.
    /// a single-column sorting key merged through the generic `SortCursor` by the special
    /// merge algorithms). It only matters for the Array container.
    ///
    /// `enable_batch_detection` (only for the Batch strategy) allows to skip the detection of
    /// batches longer than one row: `current` then reports a batch of one row (or the whole
    /// remainder of the last cursor), and the queue is restructured after every row exactly
    /// like with the Default strategy. This is for clients that can not make use of batches
    /// and merge through a cheap comparator: for them the detection is pure overhead when the
    /// keys are interleaved between the cursors.
    template <typename Cursors>
    explicit SortingQueueImpl(Cursors & cursors, bool enable_array_container = true, bool enable_batch_detection = true)
    {
        if constexpr (strategy == SortingQueueStrategy::Batch)
            batch_detection_enabled = enable_batch_detection;

        size_t size = cursors.size();
        queue.reserve(size);

        for (size_t i = 0; i < size; ++i)
        {
            if (cursors[i].empty())
                continue;

            queue.emplace_back(&cursors[i]);
        }

        if constexpr (container == SortingQueueContainer::Array)
        {
            /// The decision is based on the number of sources rather than the number of
            /// non-empty cursors: `push` re-adds sources that were empty here or removed
            /// later, so the queue can grow up to the number of sources.
            array_mode = enable_array_container && size <= max_array_container_size;
        }

        if (isArrayMode())
            std::sort(queue.begin(), queue.end(), [](const Cursor & lhs, const Cursor & rhs) { return rhs.greater(lhs); });
        else
            std::make_heap(queue.begin(), queue.end());

        if constexpr (strategy == SortingQueueStrategy::Batch)
        {
            if (!queue.empty())
                updateBatchSize();
        }
    }

    [[nodiscard]] bool isValid() const { return !queue.empty(); }

    Cursor & current() requires (strategy == SortingQueueStrategy::Default)
    {
        return queue.front();
    }

    std::pair<Cursor *, size_t> current() requires (strategy == SortingQueueStrategy::Batch)
    {
        return {&queue.front(), batch_size};
    }

    size_t size() { return queue.size(); }

    Cursor & nextChild() { return queue[nextChildIndex()]; }

    void ALWAYS_INLINE next() requires (strategy == SortingQueueStrategy::Default)
    {
        chassert(isValid());

        if (!queue.front()->isLast())
        {
            queue.front()->next();
            refreshFrontKey();
            updateTop(true /*check_in_order*/);
        }
        else
        {
            removeTop();
        }
    }

    void ALWAYS_INLINE next(size_t batch_size_value) requires (strategy == SortingQueueStrategy::Batch)
    {
        chassert(isValid());
        chassert(batch_size_value <= batch_size);
        chassert(batch_size_value > 0);

        batch_size -= batch_size_value;
        if (batch_size > 0)
        {
            queue.front()->next(batch_size_value);
            refreshFrontKey();
            return;
        }

        if (!queue.front()->isLast(batch_size_value))
        {
            queue.front()->next(batch_size_value);
            refreshFrontKey();
            /// The batch detection has already established that the next row of the front
            /// cursor is not less than the second cursor's row, so no need to check it again.
            /// Without the detection the order is unknown and must be checked.
            updateTop(/*check_in_order=*/ !batch_detection_enabled);
        }
        else
        {
            removeTop();
        }
    }

    void replaceTop(Cursor new_top)
    {
        queue.front() = new_top;
        refreshFrontKey();
        updateTop(true /*check_in_order*/);
    }

    void removeTop()
    {
        if (isArrayMode())
        {
            queue.erase(queue.begin());
        }
        else
        {
            std::pop_heap(queue.begin(), queue.end());
            queue.pop_back();
            next_child_idx = 0;
        }

        if constexpr (strategy == SortingQueueStrategy::Batch)
        {
            if (queue.empty())
                batch_size = 0;
            else
                updateBatchSize();
        }
    }

    void push(SortCursorImpl & cursor)
    {
        if (isArrayMode())
        {
            Cursor new_cursor(&cursor);
            queue.insert(queue.begin() + arrayUpperBound(new_cursor, 0), new_cursor);

            if constexpr (container == SortingQueueContainer::Array)
            {
                /// A sorted array is a valid heap layout, so the switch is free.
                if (queue.size() > max_array_container_size)
                    array_mode = false;
            }
        }
        else
        {
            queue.emplace_back(&cursor);
            std::push_heap(queue.begin(), queue.end());
            next_child_idx = 0;
        }

        if constexpr (strategy == SortingQueueStrategy::Batch)
            updateBatchSize();
    }

private:
    using Container = VectorWithMemoryTracking<Cursor>;
    Container queue;

    /// Cache comparison between first and second child if the order in queue has not been changed.
    size_t next_child_idx = 0;
    size_t batch_size = 0;

    /// Whether batches longer than one row are detected (only with the Batch strategy, see the constructor).
    bool batch_detection_enabled = true;

    /// Whether the queue currently operates as a sorted array (only with the Array container,
    /// see `SortingQueueContainer`). Above `max_array_container_size` cursors the shifts of the
    /// sorted array become noticeable, so the queue switches to the heap behavior.
    static constexpr size_t max_array_container_size = 256;
    bool array_mode = false;

    /// Must be called after every move of the front cursor.
    void ALWAYS_INLINE refreshFrontKey()
    {
        if constexpr (requires (Cursor & cursor) { cursor.refreshKey(); })
            queue.front().refreshKey();
    }

    [[nodiscard]] bool ALWAYS_INLINE isArrayMode() const
    {
        if constexpr (container == SortingQueueContainer::Heap)
            return false;
        else
            return array_mode;
    }

    /// The first position in [first, queue.size()) whose cursor is greater than the given one.
    [[nodiscard]] size_t ALWAYS_INLINE arrayUpperBound(const Cursor & cursor, size_t first) const
    {
        size_t lo = first;
        size_t hi = queue.size();
        while (lo < hi)
        {
            size_t mid = lo + (hi - lo) / 2;
            if (queue[mid].greater(cursor))
                hi = mid;
            else
                lo = mid + 1;
        }
        return lo;
    }

    size_t ALWAYS_INLINE nextChildIndex()
    {
        if (isArrayMode())
            return 1;

        if (next_child_idx == 0)
        {
            next_child_idx = 1;

            if (queue.size() > 2 && queue[1].greater(queue[2]))
                ++next_child_idx;
        }

        return next_child_idx;
    }

    /// This is adapted version of the function __sift_down from libc++.
    /// Why cannot simply use std::priority_queue?
    /// - because it doesn't support updating the top element and requires pop and push instead.
    /// Also look at "Boost.Heap" library.
    void ALWAYS_INLINE updateTop(bool check_in_order)
    {
        size_t size = queue.size();
        if (size < 2)
            return;

        if (isArrayMode())
        {
            /// Check if the front cursor is still the minimum.
            if (check_in_order && queue[1].greater(queue[0]))
            {
                if constexpr (strategy == SortingQueueStrategy::Batch)
                    updateBatchSize();
                return;
            }

            /// The front cursor is known to be not less than the second one: either the check
            /// above has just failed, or the caller has established it (the batch strategy ends
            /// a batch exactly when the next row of the front cursor is not less than the second
            /// cursor's row). Reinsert the advanced front cursor at its sorted position among the
            /// remaining ones: ceil(log2(size - 1)) comparisons, then a shift of plain pointers.
            /// With two cursors this costs no comparisons at all.
            Cursor top = queue[0];
            size_t upper = arrayUpperBound(top, 2);
            if (upper == 2)
            {
                /// The common case of interleaved keys (and the only case with two cursors):
                /// a swap instead of a call to `memmove` for a single element.
                std::swap(queue[0], queue[1]);
            }
            else
            {
                std::move(queue.begin() + 1, queue.begin() + upper, queue.begin());
                queue[upper - 1] = top;
            }

            if constexpr (strategy == SortingQueueStrategy::Batch)
                updateBatchSize();
            return;
        }

        auto begin = queue.begin();

        size_t child_idx = nextChildIndex();
        auto child_it = begin + child_idx;

        /// Check if we are in order.
        if (check_in_order && (*child_it).greater(*begin))
        {
            if constexpr (strategy == SortingQueueStrategy::Batch)
                updateBatchSize();
            return;
        }

        next_child_idx = 0;

        auto curr_it = begin;
        auto top(std::move(*begin));
        do
        {
            /// We are not in heap-order, swap the parent with it's largest child.
            *curr_it = std::move(*child_it);
            curr_it = child_it;

            // recompute the child based off of the updated parent
            child_idx = 2 * child_idx + 1;

            if (child_idx >= size)
                break;

            child_it = begin + child_idx;

            if ((child_idx + 1) < size && (*child_it).greater(*(child_it + 1)))
            {
                /// Right child exists and is greater than left child.
                ++child_it;
                ++child_idx;
            }

            /// Check if we are in order.
        } while (!((*child_it).greater(top)));
        *curr_it = std::move(top);

        if constexpr (strategy == SortingQueueStrategy::Batch)
            updateBatchSize();
    }

    [[nodiscard]] bool ALWAYS_INLINE canExtendBatch(const Cursor & first, const Cursor & next) const
    {
        /// The preceding row already won against this competitor. Repeating its key preserves
        /// both the comparison and the cursor order used to break ties.
        if constexpr (std::is_same_v<Cursor, SimpleSortCursor>)
            if (first.repeatsPreviousIndex(batch_size))
                return true;
        return next.greaterWithOffset(first, 0, batch_size);
    }

    /// Update batch size of elements that client can extract from current cursor.
    /// The common cases are handled inline: a single cursor takes its whole remainder, and a
    /// batch of one row (interleaved keys) needs only the comparison the heap would make to
    /// detect that the advanced front cursor is no longer the minimum. Longer batches are
    /// detected out of line so the hot loops of the merging algorithms stay compact.
    void ALWAYS_INLINE updateBatchSize()
    {
        chassert(!queue.empty());

        auto & begin_cursor = *queue.begin();
        size_t rows_left = begin_cursor->getSize() - begin_cursor->getPosRef();

        if (queue.size() == 1)
        {
            batch_size = rows_left;
            return;
        }

        batch_size = 1;
        if (!batch_detection_enabled)
            return;

        auto & next_child_cursor = *(queue.begin() + nextChildIndex());

        if (batch_size < rows_left && canExtendBatch(begin_cursor, next_child_cursor))
            updateBatchSizeSlow(begin_cursor, next_child_cursor, rows_left);
    }

    /// The second row of the front cursor is known to be extractable too: find the end of the batch.
    void NO_INLINE updateBatchSizeSlow(const Cursor & begin_cursor, const Cursor & next_child_cursor, size_t rows_left)
    {
        batch_size = 2;

        /// Linear detection at most 16 elements to quickly find a small batch size.
        /// This heuristic helps to avoid the overhead of the checks below for small batches.
        constexpr size_t max_linear_detection = 16;
        size_t i = 0;
        while (i < max_linear_detection && batch_size < rows_left
               && canExtendBatch(begin_cursor, next_child_cursor))
        {
            ++batch_size;
            ++i;
        }

        if (i < max_linear_detection || batch_size == rows_left)
            return;

        /// The batch is larger than the linear detection limit. Check the last row of the
        /// cursor: if even it is less than the next cursor's current row, the whole remainder
        /// forms one batch. This makes merging cursors with non-intersecting key ranges (e.g.
        /// parts sorted by the primary key that do not overlap) cost O(1) comparisons here
        /// instead of a binary search over the remainder. When the check does not hit, it
        /// costs one comparison and excludes the last row from the search below.
        if (next_child_cursor.greaterWithOffset(begin_cursor, 0, rows_left - 1))
        {
            batch_size = rows_left;
            return;
        }

        /// Galloping detection: bracket the end of the batch with exponentially growing steps.
        /// Compared to an immediate binary search over the whole remainder, this costs
        /// O(log(batch size)) comparisons on rows near the current position instead of
        /// O(log(rows left)) comparisons on far rows that miss caches - which matters when the
        /// batch is much smaller than the block. The last row is already known to be not
        /// extractable, so it bounds the bracket.
        size_t start_offset = batch_size;
        size_t end_offset = rows_left - 1;
        for (size_t step = max_linear_detection; start_offset + step < end_offset; step *= 2)
        {
            if (!next_child_cursor.greaterWithOffset(begin_cursor, 0, start_offset + step))
            {
                end_offset = start_offset + step;
                break;
            }
            start_offset += step + 1;
        }

        /// Binary search for the exact end of the batch inside the bracketed range.
        while (start_offset < end_offset)
        {
            size_t mid_offset = start_offset + (end_offset - start_offset) / 2;
            if (next_child_cursor.greaterWithOffset(begin_cursor, 0, mid_offset))
                start_offset = mid_offset + 1;
            else
                end_offset = mid_offset;
        }
        batch_size = start_offset;
    }
};

template <typename Cursor>
using SortingQueue = SortingQueueImpl<Cursor, SortingQueueStrategy::Default>;

template <typename Cursor>
using SortingQueueBatch = SortingQueueImpl<Cursor, SortingQueueStrategy::Batch>;

/// The queue type used for the given cursor: cursors with expensive comparators get the sorted
/// array container, the rest get the heap (see `SortingQueueContainer`).
template <typename Cursor, SortingQueueStrategy strategy>
using SortingQueueForCursor = SortingQueueImpl<
    Cursor,
    strategy,
    sort_cursor_compare_is_expensive<Cursor> ? SortingQueueContainer::Array : SortingQueueContainer::Heap>;

/** SortQueueVariants allow to specialize sorting queue for concrete types and sort description.
  * To access queue variant callOnVariant method must be used.
  * To access batch queue variant callOnBatchVariant method must be used.
  */
class SortQueueVariants
{
public:
    SortQueueVariants() = default;

    /// A specialized single-key cursor requires a concrete column type. A replicated
    /// key must use virtual comparisons, and compiled comparisons need full keys.
    SortQueueVariants(const DataTypes & sort_description_types, const SortDescription & sort_description, bool has_replicated_keys = false);

    SortQueueVariants(const Block & header, const SortDescription & sort_description, bool has_replicated_keys = false)
        : SortQueueVariants(extractSortDescriptionTypesFromHeader(header, sort_description), sort_description, has_replicated_keys)
    {
    }

    template <typename Func>
    decltype(auto) callOnVariant(Func && func)
    {
        return std::visit(func, default_queue_variants);
    }

    template <typename Func>
    decltype(auto) callOnBatchVariant(Func && func)
    {
        return std::visit(func, batch_queue_variants);
    }

    [[nodiscard]] bool variantSupportJITCompilation() const
    {
        return std::holds_alternative<SortingQueueForCursor<SimpleSortCursor, SortingQueueStrategy::Default>>(default_queue_variants)
            || std::holds_alternative<SortingQueueForCursor<SortCursor, SortingQueueStrategy::Default>>(default_queue_variants)
            || std::holds_alternative<SortingQueueForCursor<SortCursorWithCollation, SortingQueueStrategy::Default>>(default_queue_variants);
    }

private:
    template <typename Cursor>
    void initializeQueues()
    {
        default_queue_variants = SortingQueueForCursor<Cursor, SortingQueueStrategy::Default>();
        batch_queue_variants = SortingQueueForCursor<Cursor, SortingQueueStrategy::Batch>();
    }

    static DataTypes extractSortDescriptionTypesFromHeader(const Block & header, const SortDescription & sort_description);

    /// Every queue here is one more instantiation of everything that merges sorted data, which makes the objects of
    /// `MergingSortedAlgorithm` large (see `utils/check-large-objects.sh`). So a single key column of a type whose
    /// values are stored as integers of a width here (`Decimal32`, `Decimal64`, `DateTime64`, `Time64`, `IPv4`) uses the
    /// queues of that integer type, and the 512-bit types (`Int512`, `UInt512`, `Decimal512`), which are rare, have no
    /// queues of their own: a single column of such a type is merged with `SimpleSortCursor`, as the columns of all the
    /// types that are not here.
    template <SortingQueueStrategy strategy>
    using QueueVariants = std::variant<
        SortingQueueForCursor<SpecializedSingleColumnCachedKeySortCursor<ColumnVector<UInt8>>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnCachedKeySortCursor<ColumnVector<UInt16>>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnCachedKeySortCursor<ColumnVector<UInt32>>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnCachedKeySortCursor<ColumnVector<UInt64>>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnSortCursor<ColumnVector<UInt128>>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnSortCursor<ColumnVector<UInt256>>, strategy>,

        SortingQueueForCursor<SpecializedSingleColumnCachedKeySortCursor<ColumnVector<Int8>>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnCachedKeySortCursor<ColumnVector<Int16>>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnCachedKeySortCursor<ColumnVector<Int32>>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnCachedKeySortCursor<ColumnVector<Int64>>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnSortCursor<ColumnVector<Int128>>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnSortCursor<ColumnVector<Int256>>, strategy>,

        SortingQueueForCursor<SpecializedSingleColumnSortCursor<ColumnVector<BFloat16>>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnSortCursor<ColumnVector<Float32>>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnSortCursor<ColumnVector<Float64>>, strategy>,

        SortingQueueForCursor<SpecializedSingleColumnSortCursor<ColumnDecimal<Decimal128>>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnSortCursor<ColumnDecimal<Decimal256>>, strategy>,

        SortingQueueForCursor<SpecializedSingleColumnSortCursor<ColumnVector<UUID>>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnSortCursor<ColumnVector<IPv6>>, strategy>,

        SortingQueueForCursor<SpecializedSingleColumnSortCursor<ColumnString>, strategy>,
        SortingQueueForCursor<SpecializedSingleColumnSortCursor<ColumnFixedString>, strategy>,

        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<UInt8>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<UInt16>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<UInt32>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<UInt64>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<UInt128>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<UInt256>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<Int8>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<Int16>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<Int32>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<Int64>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<Int128>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<Int256>>, strategy>,

        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<BFloat16>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<Float32>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<Float64>>, strategy>,

        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnDecimal<Decimal128>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnDecimal<Decimal256>>, strategy>,

        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<UUID>>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnVector<IPv6>>, strategy>,

        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnString>, strategy>,
        SortingQueueForCursor<SpecializedSingleNullableColumnSortCursor<ColumnFixedString>, strategy>,

        SortingQueueForCursor<SimpleSortCursor, strategy>,
        SortingQueueForCursor<SortCursor, strategy>,
        SortingQueueForCursor<SortCursorWithCollation, strategy>>;

    using DefaultQueueVariants = QueueVariants<SortingQueueStrategy::Default>;
    using BatchQueueVariants = QueueVariants<SortingQueueStrategy::Batch>;

    DefaultQueueVariants default_queue_variants;
    BatchQueueVariants batch_queue_variants;
};

template <typename TLeftColumns, typename TRightColumns>
bool less(const TLeftColumns & lhs, const TRightColumns & rhs, size_t i, size_t j, const SortDescriptionWithPositions & descr)
{
    for (const auto & elem : descr)
    {
        size_t ind = elem.column_number;
        int res = elem.base.direction * lhs[ind]->compareAt(i, j, *rhs[ind], elem.base.nulls_direction);
        if (res < 0)
            return true;
        if (res > 0)
            return false;
    }

    return false;
}

namespace detail
{
/// column(i)` is the i-th key column and `hint(i)` its nan_direction_hint. Stops
/// early once the run is a single row.
template <typename GetColumn, typename GetHint>
size_t equalRangeEndAcrossColumns(size_t count, size_t begin, size_t end, GetColumn && column, GetHint && hint)
{
    return findKeyRangeEndAssumeSorted(
        count, begin, end, [&](size_t i, size_t from, size_t bound) { return column(i)->getEqualRangeEndAssumeSorted(from, bound, hint(i)); });
}
}

/** Multi-column overloads of IColumn::getEqualRangeEndAssumeSorted: find the end (exclusive) of the run
  * of rows that share an equal key across ALL the given key columns, starting at `begin`, within the
  * SORTED range [begin, end). Narrows sequentially - each key column shrinks the candidate end via the
  * per-column method (within column k-1's equal range, column k is itself sorted).
  */
template <typename TColumns>
size_t getEqualRangeEndAssumeSorted(const TColumns & columns, size_t begin, size_t end, int nan_direction_hint)
{
    return detail::equalRangeEndAcrossColumns(
        columns.size(), begin, end, [&](size_t i) -> decltype(auto) { return columns[i]; }, [&](size_t) { return nan_direction_hint; });
}

/** Same as above, but the key columns are selected from `columns` by `positions` (`columns[positions[k]]` is
  * the k-th key column).
  */
template <typename TColumns>
size_t getEqualRangeEndAssumeSorted(
    const TColumns & columns, std::span<const size_t> positions, size_t begin, size_t end, int nan_direction_hint)
{
    return detail::equalRangeEndAcrossColumns(
        positions.size(), begin, end, [&](size_t i) -> decltype(auto) { return columns[positions[i]]; }, [&](size_t) { return nan_direction_hint; });
}

/** Same as above, but sort description aware.
  */
template <typename TColumns, typename TSortDescription>
requires requires (const TSortDescription & d) { d.size(); d[0].nulls_direction; }
size_t getEqualRangeEndAssumeSorted(const TColumns & columns, const TSortDescription & descr, size_t begin, size_t end)
{
    return detail::equalRangeEndAcrossColumns(
        descr.size(), begin, end, [&](size_t i) -> decltype(auto) { return columns[i]; }, [&](size_t i) { return descr[i].nulls_direction; });
}

/** Same as the overloads above, for a caller that finds the runs of one range one after another (see `SortedKeyRuns`).
  * `runs` must be sized to the number of key columns and reset as `SortedKeyRuns` requires.
  */
template <typename TColumns>
ALWAYS_INLINE size_t getEqualRangeEndAssumeSorted(SortedKeyRuns & runs, const TColumns & columns, size_t begin, size_t end, int nan_direction_hint)
{
    if (columns.size() < 2)
        return getEqualRangeEndAssumeSorted(columns, begin, end, nan_direction_hint);
    chassert(runs.keySize() == columns.size());
    return runs.findRunEnd(
        begin, end, [&](size_t i, size_t from, size_t bound) { return columns[i]->getEqualRangeEndAssumeSorted(from, bound, nan_direction_hint); });
}

template <typename TColumns>
ALWAYS_INLINE size_t getEqualRangeEndAssumeSorted(
    SortedKeyRuns & runs, const TColumns & columns, std::span<const size_t> positions, size_t begin, size_t end, int nan_direction_hint)
{
    if (positions.size() < 2)
        return getEqualRangeEndAssumeSorted(columns, positions, begin, end, nan_direction_hint);
    chassert(runs.keySize() == positions.size());
    return runs.findRunEnd(
        begin,
        end,
        [&](size_t i, size_t from, size_t bound) { return columns[positions[i]]->getEqualRangeEndAssumeSorted(from, bound, nan_direction_hint); });
}

template <typename TColumns, typename TSortDescription>
requires requires (const TSortDescription & d) { d.size(); d[0].nulls_direction; }
ALWAYS_INLINE size_t getEqualRangeEndAssumeSorted(SortedKeyRuns & runs, const TColumns & columns, const TSortDescription & descr, size_t begin, size_t end)
{
    if (descr.size() < 2)
        return getEqualRangeEndAssumeSorted(columns, descr, begin, end);
    chassert(runs.keySize() == descr.size());
    return runs.findRunEnd(
        begin,
        end,
        [&](size_t i, size_t from, size_t bound) { return columns[i]->getEqualRangeEndAssumeSorted(from, bound, descr[i].nulls_direction); });
}
}
