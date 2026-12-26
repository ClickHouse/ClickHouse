#include <AggregateFunctions/SingleValueData.h>
#include <Formats/FormatSettings.h>
#include <Columns/ColumnString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Common/Arena.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentThread.h>
#include <Common/NaNUtils.h>
#include <Common/ThreadStatus.h>
#include <Common/assert_cast.h>
#include <Common/findExtreme.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/TypeTree.h>

#if USE_EMBEDDED_COMPILER
#    include <DataTypes/Native.h>
#    include <llvm/IR/IRBuilder.h>
#    include <base/extended_types.h>
#endif

#include <cmath>
#include <cstring>
#include <type_traits>


namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
extern const int TOO_LARGE_STRING_SIZE;
extern const int NOT_IMPLEMENTED;
}

namespace
{

/// The flag of row `i` is at index `i - row_begin`.
std::unique_ptr<UInt8[]>
mergeIfAndNullFlags(const UInt8 * __restrict null_map, const UInt8 * __restrict if_flags, size_t row_begin, size_t row_end)
{
    auto final_flags = std::make_unique_for_overwrite<UInt8[]>(row_end - row_begin);
    for (size_t i = row_begin; i < row_end; ++i)
        final_flags[i - row_begin] = (!null_map[i]) & !!if_flags[i];
    return final_flags;
}

}

std::optional<size_t> SingleValueDataBase::getSmallestIndex(const IColumn & column, size_t row_begin, size_t row_end) const
{
    static constexpr int nan_null_direction_hint = 1;

    if (row_begin >= row_end)
        return std::nullopt;

    /// TODO: Introduce row_begin and row_end to getPermutation
    if (row_begin != 0 || row_end != column.size())
    {
        size_t index = row_begin;
        for (size_t i = index + 1; i < row_end; i++)
            if ((column.compareAt(i, index, column, nan_null_direction_hint) < 0))
                index = i;
        return {index};
    }

    constexpr IColumn::PermutationSortDirection direction = IColumn::PermutationSortDirection::Ascending;
    constexpr IColumn::PermutationSortStability stability = IColumn::PermutationSortStability::Unstable;
    IColumn::Permutation permutation;
    constexpr UInt64 limit = 1;
    column.getPermutation(direction, stability, limit, nan_null_direction_hint, permutation);
    return {permutation[0]};
}

std::optional<size_t> SingleValueDataBase::getGreatestIndex(const IColumn & column, size_t row_begin, size_t row_end) const
{
    static constexpr int nan_null_direction_hint = -1;

    if (row_begin >= row_end)
        return std::nullopt;

    /// TODO: Introduce row_begin and row_end to getPermutation
    if (row_begin != 0 || row_end != column.size())
    {
        size_t index = row_begin;
        for (size_t i = index + 1; i < row_end; i++)
            if ((column.compareAt(i, index, column, nan_null_direction_hint) > 0))
                index = i;
        return {index};
    }

    constexpr IColumn::PermutationSortDirection direction = IColumn::PermutationSortDirection::Descending;
    constexpr IColumn::PermutationSortStability stability = IColumn::PermutationSortStability::Unstable;
    IColumn::Permutation permutation;
    constexpr UInt64 limit = 1;
    column.getPermutation(direction, stability, limit, nan_null_direction_hint, permutation);
    return {permutation[0]};
}

std::optional<size_t> SingleValueDataBase::getSmallestIndexNotNullIf(
    const IColumn & column, const UInt8 * __restrict null_map, const UInt8 * __restrict if_map, size_t row_begin, size_t row_end) const
{
    static constexpr int nan_null_direction_hint = 1;

    size_t index = row_begin;
    while ((index < row_end) && ((if_map && if_map[index] == 0) || (null_map && null_map[index] != 0)))
        index++;
    if (index == row_end)
        return std::nullopt;

    for (size_t i = index + 1; i < row_end; i++)
        if ((!if_map || if_map[i] != 0) && (!null_map || null_map[i] == 0) && (column.compareAt(i, index, column, nan_null_direction_hint) < 0))
            index = i;
    return {index};
}

std::optional<size_t> SingleValueDataBase::getGreatestIndexNotNullIf(
    const IColumn & column, const UInt8 * __restrict null_map, const UInt8 * __restrict if_map, size_t row_begin, size_t row_end) const
{
    static constexpr int nan_null_direction_hint = -1;

    size_t index = row_begin;
    while ((index < row_end) && ((if_map && if_map[index] == 0) || (null_map && null_map[index] != 0)))
        index++;
    if (index == row_end)
        return std::nullopt;

    for (size_t i = index + 1; i < row_end; i++)
        if ((!if_map || if_map[i] != 0) && (!null_map || null_map[i] == 0) && (column.compareAt(i, index, column, nan_null_direction_hint) > 0))
            index = i;
    return {index};
}

void SingleValueDataBase::setSmallest(const IColumn & column, size_t row_begin, size_t row_end, Arena * arena)
{
    auto index = getSmallestIndex(column, row_begin, row_end);
    if (index)
        setIfSmaller(column, *index, arena);
}

void SingleValueDataBase::setGreatest(const IColumn & column, size_t row_begin, size_t row_end, Arena * arena)
{
    auto index = getGreatestIndex(column, row_begin, row_end);
    if (index)
        setIfGreater(column, *index, arena);
}

void SingleValueDataBase::setSmallestNotNullIf(
    const IColumn & column,
    const UInt8 * __restrict null_map,
    const UInt8 * __restrict if_map,
    size_t row_begin,
    size_t row_end,
    Arena * arena)
{
    auto index = getSmallestIndexNotNullIf(column, null_map, if_map, row_begin, row_end);
    if (index)
        setIfSmaller(column, *index, arena);
}

void SingleValueDataBase::setGreatestNotNullIf(
    const IColumn & column,
    const UInt8 * __restrict null_map,
    const UInt8 * __restrict if_map,
    size_t row_begin,
    size_t row_end,
    Arena * arena)
{
    auto index = getGreatestIndexNotNullIf(column, null_map, if_map, row_begin, row_end);
    if (index)
        setIfGreater(column, *index, arena);
}

template <typename T>
void SingleValueDataFixed<T>::insertResultInto(IColumn & to, const DataTypePtr &) const
{
    /// value is set to 0 in the constructor (also with JIT), so no need to check has_data()
    chassert(has() || value == T{});
    assert_cast<ColVecType &>(to).getData().push_back(value);
}

template <typename T>
bool SingleValueDataFixed<T>::isEqualTo(const IColumn & column, size_t index) const
{
    return has() && assert_cast<const ColVecType &>(column).getData()[index] == value;
}

template <typename T>
bool SingleValueDataFixed<T>::isEqualTo(const SingleValueDataFixed<T> & to) const
{
    return has() && to.has() && to.value == value;
}

template <typename T>
void SingleValueDataFixed<T>::set(const IColumn & column, size_t row_num, Arena *)
{
    has_value = true;
    value = assert_cast<const ColVecType &>(column).getData()[row_num];
}

template <typename T>
void SingleValueDataFixed<T>::set(const SingleValueDataFixed<T> & to, Arena *)
{
    if (to.has())
    {
        has_value = true;
        value = to.value;
    }
}

template <typename T>
bool SingleValueDataFixed<T>::setIfSmaller(const T & to)
{
    if constexpr (is_floating_point<T>)
    {
        /// IEEE 754: !(value <= to) is true when to < value OR value is NaN.
        /// Combined with !isNaN(to) this correctly:
        ///  - rejects NaN input (except as the very first value via !has_value)
        ///  - accepts any non-NaN that replaces a NaN accumulator
        ///  - does the normal less-than comparison otherwise
        if (!has_value || (!isNaN(to) && !(value <= to)))
        {
            has_value = true;
            value = to;
            return true;
        }
        return false;
    }

    if (!has_value || to < value)
    {
        has_value = true;
        value = to;
        return true;
    }
    return false;
}

template <typename T>
bool SingleValueDataFixed<T>::setIfGreater(const T & to)
{
    if constexpr (is_floating_point<T>)
    {
        /// IEEE 754: !(value >= to) is true when to > value OR value is NaN.
        if (!has_value || (!isNaN(to) && !(value >= to)))
        {
            has_value = true;
            value = to;
            return true;
        }
        return false;
    }

    if (!has_value || to > value)
    {
        has_value = true;
        value = to;
        return true;
    }
    return false;
}

template <typename T>
bool SingleValueDataFixed<T>::wouldSetIfSmaller(const SingleValueDataFixed<T> & to) const
{
    /// Same IEEE 754 trick as setIfSmaller(const T &) — see comment there.
    if constexpr (is_floating_point<T>)
        return to.has() && (!has() || (!isNaN(to.value) && !(value <= to.value)));
    else
        return to.has() && (!has() || to.value < value);
}

template <typename T>
bool SingleValueDataFixed<T>::wouldSetIfGreater(const SingleValueDataFixed<T> & to) const
{
    if constexpr (is_floating_point<T>)
        return to.has() && (!has() || (!isNaN(to.value) && !(value >= to.value)));
    else
        return to.has() && (!has() || to.value > value);
}

template <typename T>
bool SingleValueDataFixed<T>::setIfSmaller(const SingleValueDataFixed<T> & to, Arena * arena)
{
    if (wouldSetIfSmaller(to))
    {
        set(to, arena);
        return true;
    }
    return false;
}

template <typename T>
bool SingleValueDataFixed<T>::setIfGreater(const SingleValueDataFixed<T> & to, Arena * arena)
{
    if (wouldSetIfGreater(to))
    {
        set(to, arena);
        return true;
    }
    return false;
}

template <typename T>
bool SingleValueDataFixed<T>::setIfSmaller(const IColumn & column, size_t row_num, Arena *)
{
    return setIfSmaller(assert_cast<const ColVecType &>(column).getData()[row_num]);
}

template <typename T>
bool SingleValueDataFixed<T>::setIfGreater(const IColumn & column, size_t row_num, Arena *)
{
    return setIfGreater(assert_cast<const ColVecType &>(column).getData()[row_num]);
}

template <typename T>
void SingleValueDataFixed<T>::setSmallest(const IColumn & column, size_t row_begin, size_t row_end, Arena * arena)
{
    if (row_begin >= row_end)
        return;

    const auto & vec = assert_cast<const ColVecType &>(column);
    if constexpr (has_find_extreme_implementation<T> || underlying_has_find_extreme_implementation<T>)
    {
        std::optional<T> opt = findExtremeMin(vec.getData().data(), row_begin, row_end);
        if (opt.has_value())
            setIfSmaller(*opt);
    }
    else
    {
        for (size_t i = row_begin; i < row_end; i++)
            setIfSmaller(column, i, arena);
    }
}

template <typename T>
void SingleValueDataFixed<T>::setGreatest(const IColumn & column, size_t row_begin, size_t row_end, Arena * arena)
{
    if (row_begin >= row_end)
        return;

    const auto & vec = assert_cast<const ColVecType &>(column);
    if constexpr (has_find_extreme_implementation<T> || underlying_has_find_extreme_implementation<T>)
    {
        std::optional<T> opt = findExtremeMax(vec.getData().data(), row_begin, row_end);
        if (opt.has_value())
            setIfGreater(*opt);
    }
    else
    {
        for (size_t i = row_begin; i < row_end; i++)
            setIfGreater(column, i, arena);
    }
}

template <typename T>
void SingleValueDataFixed<T>::setSmallestNotNullIf(
    const IColumn & column,
    const UInt8 * __restrict null_map,
    const UInt8 * __restrict if_map,
    size_t row_begin,
    size_t row_end,
    Arena * arena)
{
    chassert(if_map || null_map);

    const auto & vec = assert_cast<const ColVecType &>(column);
    if constexpr (has_find_extreme_implementation<T> || underlying_has_find_extreme_implementation<T>)
    {
        std::optional<T> opt;
        if (!if_map)
            opt = findExtremeMinNotNull(vec.getData().data(), null_map, row_begin, row_end);
        else if (!null_map)
            opt = findExtremeMinIf(vec.getData().data(), if_map, row_begin, row_end);
        else
        {
            auto final_flags = mergeIfAndNullFlags(null_map, if_map, row_begin, row_end);
            opt = findExtremeMinIf(vec.getData().data() + row_begin, final_flags.get(), 0, row_end - row_begin);
        }

        if (opt.has_value())
            setIfSmaller(*opt);
    }
    else
    {
        size_t index = row_begin;
        while ((index < row_end) && ((if_map && if_map[index] == 0) || (null_map && null_map[index] != 0)))
            index++;
        if (index == row_end)
            return;

        setIfSmaller(column, index, arena);

        for (size_t i = index + 1; i < row_end; i++)
            if ((!if_map || if_map[i] != 0) && (!null_map || null_map[i] == 0))
                setIfSmaller(column, i, arena);
    }
}

template <typename T>
void SingleValueDataFixed<T>::setGreatestNotNullIf(
    const IColumn & column,
    const UInt8 * __restrict null_map,
    const UInt8 * __restrict if_map,
    size_t row_begin,
    size_t row_end,
    Arena * arena)
{
    chassert(if_map || null_map);

    const auto & vec = assert_cast<const ColVecType &>(column);
    if constexpr (has_find_extreme_implementation<T> || underlying_has_find_extreme_implementation<T>)
    {
        std::optional<T> opt;
        if (!if_map)
            opt = findExtremeMaxNotNull(vec.getData().data(), null_map, row_begin, row_end);
        else if (!null_map)
            opt = findExtremeMaxIf(vec.getData().data(), if_map, row_begin, row_end);
        else
        {
            auto final_flags = mergeIfAndNullFlags(null_map, if_map, row_begin, row_end);
            opt = findExtremeMaxIf(vec.getData().data() + row_begin, final_flags.get(), 0, row_end - row_begin);
        }

        if (opt.has_value())
            setIfGreater(*opt);
    }
    else
    {
        size_t index = row_begin;
        while ((index < row_end) && ((if_map && if_map[index] == 0) || (null_map && null_map[index] != 0)))
            index++;
        if (index == row_end)
            return;

        setIfGreater(column, index, arena);

        for (size_t i = index + 1; i < row_end; i++)
            if ((!if_map || if_map[i] != 0) && (!null_map || null_map[i] == 0))
                setIfGreater(column, i, arena);
    }
}

/// Fallback for types without a `findExtreme*Index` implementation (128/256-bit integers and decimals): a scalar scan
/// that updates the index behind a branch. The index is kept behind an opaque pointer (hence NO_INLINE) so that the
/// compiler does not turn the branch into a chain of selects: clang 23 on AArch64 does that for the inlined loop, and
/// on monotonic input, where the branch is perfectly predictable, the select chain makes every iteration wait for the
/// previous one and the scan gets 3x slower.
template <typename T, bool is_min>
static NO_INLINE void findExtremeIndexScalarImpl(const T * __restrict ptr, size_t i, size_t row_end, size_t * __restrict index)
{
    for (; i < row_end; i++)
    {
        if constexpr (is_min)
        {
            if (ptr[i] < ptr[*index])
                *index = i;
        }
        else
        {
            if (ptr[i] > ptr[*index])
                *index = i;
        }
    }
}

template <typename T>
std::optional<size_t> SingleValueDataFixed<T>::getSmallestIndex(const IColumn & column, size_t row_begin, size_t row_end) const
{
    if (row_begin >= row_end)
        return std::nullopt;

    const auto & vec = assert_cast<const ColVecType &>(column);
    if constexpr (has_find_extreme_index_implementation<T>)
    {
        return findExtremeMinIndex(vec.getData().data(), row_begin, row_end);
    }
    {
        size_t index = row_begin;
        if constexpr (is_floating_point<T>)
        {
            /// Skip leading NaN values to find a non-NaN starting point
            while (index < row_end && isNaN(vec.getData()[index]))
                ++index;
            chassert(index <= row_end);
            if (index == row_end)
                return {row_begin}; /// All NaN, return first
            for (size_t i = index + 1; i < row_end; i++)
                if (!isNaN(vec.getData()[i]) && vec.getData()[i] < vec.getData()[index])
                    index = i;
        }
        else
        {
            findExtremeIndexScalarImpl<T, true>(vec.getData().data(), index + 1, row_end, &index);
        }
        return index;
    }
}

template <typename T>
std::optional<size_t> SingleValueDataFixed<T>::getGreatestIndex(const IColumn & column, size_t row_begin, size_t row_end) const
{
    if (row_begin >= row_end)
        return std::nullopt;

    const auto & vec = assert_cast<const ColVecType &>(column);
    if constexpr (has_find_extreme_index_implementation<T>)
        return findExtremeMaxIndex(vec.getData().data(), row_begin, row_end);

    {
        size_t index = row_begin;
        if constexpr (is_floating_point<T>)
        {
            while (index < row_end && isNaN(vec.getData()[index]))
                ++index;
            chassert(index <= row_end);
            if (index == row_end)
                return {row_begin};
            for (size_t i = index + 1; i < row_end; i++)
                if (!isNaN(vec.getData()[i]) && vec.getData()[i] > vec.getData()[index])
                    index = i;
        }
        else
        {
            findExtremeIndexScalarImpl<T, false>(vec.getData().data(), index + 1, row_end, &index);
        }
        return index;
    }
}

template <typename T>
std::optional<size_t> SingleValueDataFixed<T>::getSmallestIndexNotNullIf(
    const IColumn & column, const UInt8 * __restrict null_map, const UInt8 * __restrict if_map, size_t row_begin, size_t row_end) const
{
    if (row_begin >= row_end)
        return std::nullopt;

    const auto & vec = assert_cast<const ColVecType &>(column);
    const auto & vec_data = vec.getData();

    if constexpr (has_find_extreme_index_implementation<T>)
    {
        std::optional<T> opt;
        if (!if_map)
        {
            opt = findExtremeMinNotNull(vec.getData().data(), null_map, row_begin, row_end);
            if (!opt.has_value())
                return std::nullopt;
            T smallest = *opt;
            for (size_t i = row_begin; i < row_end; i++)
            {
                if constexpr (is_floating_point<T>)
                {
                    /// We search for the exact byte representation, not the default floating point equal, otherwise we might not find the value (NaN)
                    static_assert(std::is_trivial_v<T> && std::is_standard_layout_v<T>);
                    if (!null_map[i] && std::memcmp(&vec_data[i], &smallest, sizeof(T)) == 0) // NOLINT (we are comparing FP with memcmp on purpose)
                        return {i};
                }
                else
                {
                    if (!null_map[i] && vec_data[i] == smallest)
                        return {i};
                }
            }
        }
        else if (!null_map)
        {
            opt = findExtremeMinIf(vec.getData().data(), if_map, row_begin, row_end);
            if (!opt.has_value())
                return std::nullopt;
            T smallest = *opt;
            for (size_t i = row_begin; i < row_end; i++)
            {
                if constexpr (is_floating_point<T>)
                {
                    static_assert(std::is_trivial_v<T> && std::is_standard_layout_v<T>);
                    if (if_map[i] && std::memcmp(&vec_data[i], &smallest, sizeof(T)) == 0) // NOLINT (we are comparing FP with memcmp on purpose)
                        return {i};
                }
                else
                {
                    if (if_map[i] && vec_data[i] == smallest)
                        return {i};
                }
            }
        }
        else
        {
            auto final_flags = mergeIfAndNullFlags(null_map, if_map, row_begin, row_end);
            opt = findExtremeMinIf(vec.getData().data() + row_begin, final_flags.get(), 0, row_end - row_begin);
            if (!opt.has_value())
                return std::nullopt;
            T smallest = *opt;
            for (size_t i = row_begin; i < row_end; i++)
            {
                if constexpr (is_floating_point<T>)
                {
                    static_assert(std::is_trivial_v<T> && std::is_standard_layout_v<T>);
                    if (final_flags[i - row_begin] && std::memcmp(&vec_data[i], &smallest, sizeof(T)) == 0) // NOLINT (we are comparing FP with memcmp on purpose)
                        return {i};
                }
                else
                {
                    if (final_flags[i - row_begin] && vec_data[i] == smallest)
                        return {i};
                }
            }
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to find index");
    }
    else
    {
        /// Find the first valid (non-null, satisfying if-condition) element, skipping NaN for floats.
        /// Save the first valid index in case all valid elements are NaN.
        size_t first_valid = row_begin;
        while (first_valid < row_end
            && ((if_map && if_map[first_valid] == 0) || (null_map && null_map[first_valid] != 0)))
            first_valid++;
        if (first_valid == row_end)
            return std::nullopt;

        size_t index = first_valid;
        if constexpr (is_floating_point<T>)
        {
            while (index < row_end
                && ((if_map && if_map[index] == 0) || (null_map && null_map[index] != 0) || isNaN(vec_data[index])))
                index++;
            if (index == row_end)
                return {first_valid}; /// All valid elements are NaN, return the first valid one
            for (size_t i = index + 1; i < row_end; i++)
                if ((!if_map || if_map[i] != 0) && (!null_map || null_map[i] == 0)
                    && !isNaN(vec_data[i]) && (vec_data[i] < vec_data[index]))
                    index = i;
        }
        else
        {
            for (size_t i = index + 1; i < row_end; i++)
                if ((!if_map || if_map[i] != 0) && (!null_map || null_map[i] == 0) && (vec_data[i] < vec_data[index]))
                    index = i;
        }
        return {index};
    }
}

template <typename T>
std::optional<size_t> SingleValueDataFixed<T>::getGreatestIndexNotNullIf(
    const IColumn & column, const UInt8 * __restrict null_map, const UInt8 * __restrict if_map, size_t row_begin, size_t row_end) const
{
    if (row_begin >= row_end)
        return std::nullopt;

    const auto & vec = assert_cast<const ColVecType &>(column);
    const auto & vec_data = vec.getData();

    if constexpr (has_find_extreme_index_implementation<T>)
    {
        std::optional<T> opt;
        if (!if_map)
        {
            opt = findExtremeMaxNotNull(vec.getData().data(), null_map, row_begin, row_end);
            if (!opt.has_value())
                return std::nullopt;
            T greatest = *opt;
            for (size_t i = row_begin; i < row_end; i++)
            {
                if constexpr (is_floating_point<T>)
                {
                    static_assert(std::is_trivial_v<T> && std::is_standard_layout_v<T>);
                    if (!null_map[i] && std::memcmp(&vec_data[i], &greatest, sizeof(T)) == 0) // NOLINT (we are comparing FP with memcmp on purpose)
                        return {i};
                }
                else
                {
                    if (!null_map[i] && vec_data[i] == greatest)
                        return {i};
                }
            }
        }
        else if (!null_map)
        {
            opt = findExtremeMaxIf(vec.getData().data(), if_map, row_begin, row_end);
            if (!opt.has_value())
                return std::nullopt;
            T greatest = *opt;
            for (size_t i = row_begin; i < row_end; i++)
            {
                if constexpr (is_floating_point<T>)
                {
                    static_assert(std::is_trivial_v<T> && std::is_standard_layout_v<T>);
                    if (if_map[i] && std::memcmp(&vec_data[i], &greatest, sizeof(T)) == 0) // NOLINT (we are comparing FP with memcmp on purpose)
                        return {i};
                }
                else
                {
                    if (if_map[i] && vec_data[i] == greatest)
                        return {i};
                }
            }
        }
        else
        {
            auto final_flags = mergeIfAndNullFlags(null_map, if_map, row_begin, row_end);
            opt = findExtremeMaxIf(vec.getData().data() + row_begin, final_flags.get(), 0, row_end - row_begin);
            if (!opt.has_value())
                return std::nullopt;
            T greatest = *opt;
            for (size_t i = row_begin; i < row_end; i++)
            {
                if constexpr (is_floating_point<T>)
                {
                    static_assert(std::is_trivial_v<T> && std::is_standard_layout_v<T>);
                    if (final_flags[i - row_begin] && std::memcmp(&vec_data[i], &greatest, sizeof(T)) == 0) // NOLINT (we are comparing FP with memcmp on purpose)
                        return {i};
                }
                else
                {
                    if (final_flags[i - row_begin] && vec_data[i] == greatest)
                        return {i};
                }
            }
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Failed to find index");
    }
    else
    {
        size_t first_valid = row_begin;
        while (first_valid < row_end
            && ((if_map && if_map[first_valid] == 0) || (null_map && null_map[first_valid] != 0)))
            first_valid++;
        if (first_valid == row_end)
            return std::nullopt;

        size_t index = first_valid;
        if constexpr (is_floating_point<T>)
        {
            while (index < row_end
                && ((if_map && if_map[index] == 0) || (null_map && null_map[index] != 0) || isNaN(vec_data[index])))
                index++;
            if (index == row_end)
                return {first_valid};
            for (size_t i = index + 1; i < row_end; i++)
                if ((!if_map || if_map[i] != 0) && (!null_map || null_map[i] == 0)
                    && !isNaN(vec_data[i]) && (vec_data[i] > vec_data[index]))
                    index = i;
        }
        else
        {
            for (size_t i = index + 1; i < row_end; i++)
                if ((!if_map || if_map[i] != 0) && (!null_map || null_map[i] == 0) && (vec_data[i] > vec_data[index]))
                    index = i;
        }
        return {index};
    }
}


#if USE_EMBEDDED_COMPILER

template <typename T>
bool SingleValueDataFixed<T>::isCompilable(const IDataType & type)
{
    return canBeNativeType(type);
}

template <typename T>
llvm::Value * SingleValueDataFixed<T>::getValuePtrFromAggregateDataPtr(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr)
{
    llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);
    auto * value_ptr = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), aggregate_data_ptr, value_offset);
    return value_ptr;
}

template <typename T>
llvm::Value * SingleValueDataFixed<T>::getValueFromAggregateDataPtr(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr)
{
    llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);
    auto * type = toNativeType<T>(builder);
    auto * value_ptr = getValuePtrFromAggregateDataPtr(builder, aggregate_data_ptr);
    auto * res = b.CreateLoad(type, value_ptr);
    res->setAlignment(llvm::Align(alignof(T)));
    return res;
}

template <typename T>
llvm::Value * SingleValueDataFixed<T>::getHasValuePtrFromAggregateDataPtr(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr)
{
    llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);
    auto * has_value_ptr = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), aggregate_data_ptr, has_value_offset);
    return has_value_ptr;
}

template <typename T>
llvm::Value * SingleValueDataFixed<T>::getHasValueFromAggregateDataPtr(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr)
{
    llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);
    auto * has_value_ptr = getHasValuePtrFromAggregateDataPtr(builder, aggregate_data_ptr);
    auto * res = b.CreateLoad(b.getInt1Ty(), has_value_ptr);
    res->setAlignment(llvm::Align(alignof(T)));
    return res;
}

template <typename T>
void SingleValueDataFixed<T>::compileCreate(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr)
{
    llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);
    /// We initialize everything to 0 so both has_data and value are initialized
    /// Note that getResult uses the knowledge that value is 0 with no data, both with and without JIT,
    /// to skip a check
    b.CreateMemSet(
        b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), aggregate_data_ptr, 0),
        llvm::ConstantInt::get(b.getInt8Ty(), 0),
        sizeof(SingleValueDataFixed<T>),
        llvm::assumeAligned(alignof(SingleValueDataFixed<T>)));
}

template <typename T>
llvm::Value * SingleValueDataFixed<T>::compileGetResult(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr)
{
    /// value is set to 0 in the constructor, so no need to check has_data()
    return getValueFromAggregateDataPtr(builder, aggregate_data_ptr);
}

template <typename T>
void SingleValueDataFixed<T>::compileSetValueFromNumber(
    llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, llvm::Value * value_to_check)
{
    llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

    auto * has_value_ptr = getHasValuePtrFromAggregateDataPtr(builder, aggregate_data_ptr);
    b.CreateStore(b.getTrue(), has_value_ptr)->setAlignment(llvm::Align(alignof(T)));

    auto * value_ptr = getValuePtrFromAggregateDataPtr(b, aggregate_data_ptr);
    b.CreateStore(value_to_check, value_ptr)->setAlignment(llvm::Align(alignof(T)));
}

template <typename T>
void SingleValueDataFixed<T>::compileSetValueFromAggregation(
    llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, llvm::Value * aggregate_data_src_ptr)
{
    auto * value_src = getValueFromAggregateDataPtr(builder, aggregate_data_src_ptr);
    compileSetValueFromNumber(builder, aggregate_data_ptr, value_src);
}

template <typename T>
void SingleValueDataFixed<T>::compileAny(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, llvm::Value * value_to_check)
{
    llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

    auto * head = b.GetInsertBlock();
    auto * join_block = llvm::BasicBlock::Create(head->getContext(), "join_block", head->getParent());
    auto * if_should_change = llvm::BasicBlock::Create(head->getContext(), "if_should_change", head->getParent());

    auto * has_value_value = getHasValueFromAggregateDataPtr(b, aggregate_data_ptr);
    b.CreateCondBr(has_value_value, join_block, if_should_change);

    b.SetInsertPoint(if_should_change);
    compileSetValueFromNumber(builder, aggregate_data_ptr, value_to_check);
    b.CreateBr(join_block);

    b.SetInsertPoint(join_block);
}

template <typename T>
void SingleValueDataFixed<T>::compileAnyMerge(
    llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr)
{
    llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

    auto * head = b.GetInsertBlock();
    auto * join_block = llvm::BasicBlock::Create(head->getContext(), "join_block", head->getParent());
    auto * if_should_change = llvm::BasicBlock::Create(head->getContext(), "if_should_change", head->getParent());

    auto * has_value_dst = getHasValueFromAggregateDataPtr(b, aggregate_data_dst_ptr);
    auto * has_value_src = getHasValueFromAggregateDataPtr(b, aggregate_data_src_ptr);
    b.CreateCondBr(b.CreateAnd(b.CreateNot(has_value_dst), has_value_src), if_should_change, join_block);

    b.SetInsertPoint(if_should_change);
    compileSetValueFromAggregation(builder, aggregate_data_dst_ptr, aggregate_data_src_ptr);
    b.CreateBr(join_block);

    b.SetInsertPoint(join_block);
}

template <typename T>
void SingleValueDataFixed<T>::compileAnyLast(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, llvm::Value * value_to_check)
{
    compileSetValueFromNumber(builder, aggregate_data_ptr, value_to_check);
}

template <typename T>
void SingleValueDataFixed<T>::compileAnyLastMerge(
    llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr)
{
    llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

    auto * head = b.GetInsertBlock();
    auto * join_block = llvm::BasicBlock::Create(head->getContext(), "join_block", head->getParent());
    auto * if_should_change = llvm::BasicBlock::Create(head->getContext(), "if_should_change", head->getParent());

    auto * has_value_src = getHasValueFromAggregateDataPtr(b, aggregate_data_src_ptr);
    b.CreateCondBr(has_value_src, if_should_change, join_block);

    b.SetInsertPoint(if_should_change);
    compileSetValueFromAggregation(builder, aggregate_data_dst_ptr, aggregate_data_src_ptr);
    b.CreateBr(join_block);

    b.SetInsertPoint(join_block);
}

template <typename T>
template <bool isMin>
void SingleValueDataFixed<T>::compileMinMax(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, llvm::Value * value_to_check)
{
    llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

    auto * has_value_value = getHasValueFromAggregateDataPtr(b, aggregate_data_ptr);
    auto * value = getValueFromAggregateDataPtr(b, aggregate_data_ptr);

    auto * head = b.GetInsertBlock();

    auto * join_block = llvm::BasicBlock::Create(head->getContext(), "join_block", head->getParent());
    auto * if_should_change = llvm::BasicBlock::Create(head->getContext(), "if_should_change", head->getParent());

    /// Use ClickHouse's is_signed_v which, unlike std::numeric_limits<T>::is_signed, is specialized
    /// for Decimal and wide integer types.
    constexpr bool is_signed = is_signed_v<T>;

    llvm::Value * should_change_after_comparison = nullptr;

    if constexpr (isMin)
    {
        if (value_to_check->getType()->isIntegerTy())
            should_change_after_comparison = is_signed ? b.CreateICmpSLT(value_to_check, value) : b.CreateICmpULT(value_to_check, value);
        else
            should_change_after_comparison = b.CreateFCmpOLT(value_to_check, value);
    }
    else
    {
        if (value_to_check->getType()->isIntegerTy())
            should_change_after_comparison = is_signed ? b.CreateICmpSGT(value_to_check, value) : b.CreateICmpUGT(value_to_check, value);
        else
            should_change_after_comparison = b.CreateFCmpOGT(value_to_check, value);
    }

    /// For floating point: NaN should never win the comparison.
    /// should_change = !isNaN(value_to_check) && (isNaN(current_value) || ordered_comparison)
    if constexpr (is_floating_point<T>)
    {
        auto * value_to_check_is_nan = b.CreateFCmpUNO(value_to_check, value_to_check);
        auto * current_is_nan = b.CreateFCmpUNO(value, value);
        should_change_after_comparison = b.CreateAnd(
            b.CreateNot(value_to_check_is_nan),
            b.CreateOr(current_is_nan, should_change_after_comparison));
    }

    b.CreateCondBr(b.CreateOr(b.CreateNot(has_value_value), should_change_after_comparison), if_should_change, join_block);

    b.SetInsertPoint(if_should_change);
    compileSetValueFromNumber(builder, aggregate_data_ptr, value_to_check);
    b.CreateBr(join_block);

    b.SetInsertPoint(join_block);
}


template <typename T>
template <bool isMin>
void SingleValueDataFixed<T>::compileMinMaxMerge(
    llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr)
{
    llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

    auto * has_value_dst = getHasValueFromAggregateDataPtr(b, aggregate_data_dst_ptr);
    auto * value_dst = getValueFromAggregateDataPtr(b, aggregate_data_dst_ptr);

    auto * has_value_src = getHasValueFromAggregateDataPtr(b, aggregate_data_src_ptr);
    auto * value_src = getValueFromAggregateDataPtr(b, aggregate_data_src_ptr);

    auto * head = b.GetInsertBlock();

    auto * join_block = llvm::BasicBlock::Create(head->getContext(), "join_block", head->getParent());
    auto * if_should_change = llvm::BasicBlock::Create(head->getContext(), "if_should_change", head->getParent());

    constexpr bool is_signed = is_signed_v<T>;

    llvm::Value * should_change_after_comparison = nullptr;

    if constexpr (isMin)
    {
        if (value_src->getType()->isIntegerTy())
            should_change_after_comparison = is_signed ? b.CreateICmpSLT(value_src, value_dst) : b.CreateICmpULT(value_src, value_dst);
        else
            should_change_after_comparison = b.CreateFCmpOLT(value_src, value_dst);
    }
    else
    {
        if (value_src->getType()->isIntegerTy())
            should_change_after_comparison = is_signed ? b.CreateICmpSGT(value_src, value_dst) : b.CreateICmpUGT(
                    value_src, value_dst);
        else
            should_change_after_comparison = b.CreateFCmpOGT(value_src, value_dst);
    }

    if constexpr (is_floating_point<T>)
    {
        auto * src_is_nan = b.CreateFCmpUNO(value_src, value_src);
        auto * dst_is_nan = b.CreateFCmpUNO(value_dst, value_dst);
        should_change_after_comparison = b.CreateAnd(
            b.CreateNot(src_is_nan),
            b.CreateOr(dst_is_nan, should_change_after_comparison));
    }

    b.CreateCondBr(
        b.CreateAnd(has_value_src, b.CreateOr(b.CreateNot(has_value_dst), should_change_after_comparison)), if_should_change, join_block);

    b.SetInsertPoint(if_should_change);
    compileSetValueFromAggregation(builder, aggregate_data_dst_ptr, aggregate_data_src_ptr);
    b.CreateBr(join_block);

    b.SetInsertPoint(join_block);
}

template <typename T>
void SingleValueDataFixed<T>::compileMin(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, llvm::Value * value_to_check)
{
    return compileMinMax<true>(builder, aggregate_data_ptr, value_to_check);
}

template <typename T>
void SingleValueDataFixed<T>::compileMinMerge(
    llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr)
{
    return compileMinMaxMerge<true>(builder, aggregate_data_dst_ptr, aggregate_data_src_ptr);
}

template <typename T>
void SingleValueDataFixed<T>::compileMax(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, llvm::Value * value_to_check)
{
    return compileMinMax<false>(builder, aggregate_data_ptr, value_to_check);
}

template <typename T>
void SingleValueDataFixed<T>::compileMaxMerge(
    llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr)
{
    return compileMinMaxMerge<false>(builder, aggregate_data_dst_ptr, aggregate_data_src_ptr);
}

#endif


#define DISPATCH(TYPE) template struct SingleValueDataFixed<TYPE>;

FOR_SINGLE_VALUE_NUMERIC_TYPES(DISPATCH)
FOR_SINGLE_VALUE_WIDE_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH


template <typename T>
SingleValueDataNumeric<T>::SingleValueDataNumeric()
{
    new (&memory) SingleValueDataFixed<T>;
}

/// No need to deallocate or do anything, since SingleValueDataFixed<T> uses only static storage
template <typename T>
SingleValueDataNumeric<T>::~SingleValueDataNumeric() = default;

template <typename T>
bool SingleValueDataNumeric<T>::has() const
{
    return memory.get().has();
}

template <typename T>
void SingleValueDataNumeric<T>::insertResultInto(IColumn & to, const DataTypePtr & type) const
{
    return memory.get().insertResultInto(to, type);
}

template <typename T>
void SingleValueDataNumeric<T>::write(WriteBuffer & buf, const ISerialization & serialization) const
{
    return memory.get().write(buf, serialization);
}

template <typename T>
void SingleValueDataNumeric<T>::read(ReadBuffer & buf, const ISerialization & serialization, const DataTypePtr & type, Arena * arena)
{
    return memory.get().read(buf, serialization, type, arena);
}

template <typename T>
bool SingleValueDataNumeric<T>::isEqualTo(const IColumn & column, size_t index) const
{
    return memory.get().isEqualTo(column, index);
}

template <typename T>
bool SingleValueDataNumeric<T>::isEqualTo(const SingleValueDataBase & to) const
{
    /// to.has() is checked in memory.get().isEqualTo
    auto const & other = assert_cast<const Self &>(to);
    return memory.get().isEqualTo(other.memory.get());
}

template <typename T>
void SingleValueDataNumeric<T>::set(const IColumn & column, size_t row_num, Arena * arena)
{
    return memory.get().set(column, row_num, arena);
}

template <typename T>
void SingleValueDataNumeric<T>::set(const SingleValueDataBase & to, Arena * arena)
{
    /// to.has() is checked in memory.get().set
    auto const & other = assert_cast<const Self &>(to);
    return memory.get().set(other.memory.get(), arena);
}

template <typename T>
bool SingleValueDataNumeric<T>::setIfSmaller(const SingleValueDataBase & to, Arena * arena)
{
    /// to.has() is checked in memory.get().setIfSmaller
    auto const & other = assert_cast<const Self &>(to);
    return memory.get().setIfSmaller(other.memory.get(), arena);
}

template <typename T>
bool SingleValueDataNumeric<T>::setIfGreater(const SingleValueDataBase & to, Arena * arena)
{
    /// to.has() is checked in memory.get().setIfGreater
    auto const & other = assert_cast<const Self &>(to);
    return memory.get().setIfGreater(other.memory.get(), arena);
}

template <typename T>
bool SingleValueDataNumeric<T>::wouldSetIfSmaller(const SingleValueDataBase & other) const
{
    return memory.get().wouldSetIfSmaller(assert_cast<const Self &>(other).memory.get());
}

template <typename T>
bool SingleValueDataNumeric<T>::wouldSetIfGreater(const SingleValueDataBase & other) const
{
    return memory.get().wouldSetIfGreater(assert_cast<const Self &>(other).memory.get());
}

template <typename T>
bool SingleValueDataNumeric<T>::setIfSmaller(const IColumn & column, size_t row_num, Arena * arena)
{
    return memory.get().setIfSmaller(column, row_num, arena);
}

template <typename T>
bool SingleValueDataNumeric<T>::setIfGreater(const IColumn & column, size_t row_num, Arena * arena)
{
    return memory.get().setIfGreater(column, row_num, arena);
}

template <typename T>
void SingleValueDataNumeric<T>::setSmallest(const IColumn & column, size_t row_begin, size_t row_end, Arena * arena)
{
    return memory.get().setSmallest(column, row_begin, row_end, arena);
}

template <typename T>
void SingleValueDataNumeric<T>::setGreatest(const IColumn & column, size_t row_begin, size_t row_end, Arena * arena)
{
    return memory.get().setGreatest(column, row_begin, row_end, arena);
}

template <typename T>
void SingleValueDataNumeric<T>::setSmallestNotNullIf(
    const IColumn & column,
    const UInt8 * __restrict null_map,
    const UInt8 * __restrict if_map,
    size_t row_begin,
    size_t row_end,
    Arena * arena)
{
    return memory.get().setSmallestNotNullIf(column, null_map, if_map, row_begin, row_end, arena);
}

template <typename T>
void SingleValueDataNumeric<T>::setGreatestNotNullIf(
    const IColumn & column,
    const UInt8 * __restrict null_map,
    const UInt8 * __restrict if_map,
    size_t row_begin,
    size_t row_end,
    Arena * arena)
{
    return memory.get().setGreatestNotNullIf(column, null_map, if_map, row_begin, row_end, arena);
}

template <typename T>
std::optional<size_t> SingleValueDataNumeric<T>::getSmallestIndex(const IColumn & column, size_t row_begin, size_t row_end) const
{
    return memory.get().getSmallestIndex(column, row_begin, row_end);
}

template <typename T>
std::optional<size_t> SingleValueDataNumeric<T>::getGreatestIndex(const IColumn & column, size_t row_begin, size_t row_end) const
{
    return memory.get().getGreatestIndex(column, row_begin, row_end);
}

template <typename T>
std::optional<size_t> SingleValueDataNumeric<T>::getSmallestIndexNotNullIf(
    const IColumn & column, const UInt8 * __restrict null_map, const UInt8 * __restrict if_map, size_t row_begin, size_t row_end) const
{
    return memory.get().getSmallestIndexNotNullIf(column, null_map, if_map, row_begin, row_end);
}

template <typename T>
std::optional<size_t> SingleValueDataNumeric<T>::getGreatestIndexNotNullIf(
    const IColumn & column, const UInt8 * __restrict null_map, const UInt8 * __restrict if_map, size_t row_begin, size_t row_end) const
{
    return memory.get().getGreatestIndexNotNullIf(column, null_map, if_map, row_begin, row_end);
}

#define DISPATCH(TYPE) template struct SingleValueDataNumeric<TYPE>;

FOR_SINGLE_VALUE_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH

/// String

char * SingleValueDataString::getDataMutable()
{
    return isSmall() ? small_data : large_data;
}

const char * SingleValueDataString::getData() const
{
    return isSmall() ? small_data : large_data;
}

std::string_view SingleValueDataString::getStringView() const
{
    return std::string_view{getData(), size - 1};
}

void SingleValueDataString::allocateLargeDataIfNeeded(UInt32 size_to_reserve, Arena * arena)
{
    if (capacity < size_to_reserve)
    {
        if (unlikely(MAX_STRING_SIZE < size_to_reserve))
            throw Exception(
                ErrorCodes::TOO_LARGE_STRING_SIZE, "String size is too big ({}), maximum: {}", size_to_reserve, MAX_STRING_SIZE);

        size_t rounded_capacity = roundUpToPowerOfTwoOrZero(size_to_reserve);
        chassert(rounded_capacity <= MAX_STRING_SIZE + 1); /// rounded_capacity <= 2^31
        capacity = static_cast<UInt32>(rounded_capacity);

        /// Don't free large_data here.
        large_data = arena->alloc(capacity);
    }
}

void SingleValueDataString::changeImpl(std::string_view value, Arena * arena)
{
    if (unlikely(MAX_STRING_SIZE < value.size()))
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "String size is too big ({}), maximum: {}", value.size(), MAX_STRING_SIZE);

    UInt32 value_size = static_cast<UInt32>(value.size());

    if (value_size <= MAX_SMALL_STRING_SIZE && isSmall())
    {
        /// Don't free large_data here.
        size = value_size + 1;

        if (value_size > 0)
            memcpy(small_data, value.data(), value.size());
    }
    else
    {
        allocateLargeDataIfNeeded(value_size, arena);

        size = value_size + 1;
        memcpy(large_data, value.data(), value.size());
    }
}

ALWAYS_INLINE void SingleValueDataString::insertResultInto(IColumn & to, const DataTypePtr &) const
{
    if (has())
        assert_cast<ColumnString &>(to).insertData(getData(), size - 1);
    else
        assert_cast<ColumnString &>(to).insertDefault();
}

void SingleValueDataString::write(WriteBuffer & buf, const ISerialization & /*serialization*/) const
{
    if (unlikely(MAX_STRING_SIZE < size))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "String size is too big ({}), it's a bug", size);

    /// For serialization we use signed Int32 (for historical reasons), -1 means "no value"
    /// The strings are serialized as zero terminated.
    Int32 size_to_write = size ? size : -1;
    writeBinaryLittleEndian(size_to_write, buf);
    if (has())
    {
        buf.write(getData(), size - 1);
        buf.write('\0');
    }
}

void SingleValueDataString::read(ReadBuffer & buf, const ISerialization & /*serialization*/, const DataTypePtr & /*type*/, Arena * arena)
{
    /// For serialization we use signed Int32 (for historical reasons), -1 means "no value"
    Int32 rhs_size_signed = 0;
    readBinaryLittleEndian(rhs_size_signed, buf);

    if (rhs_size_signed < 0)
    {
        /// Don't free large_data here.
        size = 0;
        return;
    }

    /// Compatibility with an invalid format in certain old versions.
    if (rhs_size_signed == 0)
    {
        /// Don't free large_data here.
        size = 1;
        return;
    }

    /// The strings are serialized as zero terminated.
    char last_char = 0;

    UInt32 rhs_size = rhs_size_signed;
    if (rhs_size <= MAX_SMALL_STRING_SIZE + 1 && isSmall())
    {
        /// Don't free large_data here.
        size = rhs_size;
        buf.readStrict(small_data, size - 1);
        readChar(last_char, buf);
    }
    else
    {
        size = rhs_size;
        allocateLargeDataIfNeeded(size - 1, arena);
        buf.readStrict(large_data, size - 1);
        readChar(last_char, buf);
    }

    /// Compatibility with an invalid format in certain old versions.
    if (last_char != 0)
    {
        if (size < MAX_SMALL_STRING_SIZE + 1 && isSmall())
        {
            small_data[size - 1] = last_char;
        }
        else if (size == MAX_SMALL_STRING_SIZE + 1 && isSmall())
        {
            String tmp;
            tmp.reserve(size);
            tmp.assign(small_data, size - 1);
            tmp += last_char;

            allocateLargeDataIfNeeded(size, arena);
            memcpy(large_data, tmp.data(), size);
        }
        else
        {
            /// The buffer was allocated for `size - 1` bytes above, so it may have no room for the appended byte.
            if (capacity < size)
            {
                /// Arena allocations remain valid until the Arena is destroyed.
                const char * old_data = large_data;
                allocateLargeDataIfNeeded(size, arena);
                memcpy(large_data, old_data, size - 1);
            }
            large_data[size - 1] = last_char;
        }
        ++size;
    }
}

bool SingleValueDataString::isEqualTo(const IColumn & column, size_t row_num) const
{
    return has() && assert_cast<const ColumnString &>(column).getDataAt(row_num) == getStringView();
}

bool SingleValueDataString::isEqualTo(const SingleValueDataBase & other) const
{
    auto const & to = assert_cast<const Self &>(other);
    return has() && to.has() && to.getStringView() == getStringView();
}

void SingleValueDataString::set(const IColumn & column, size_t row_num, Arena * arena)
{
    changeImpl(assert_cast<const ColumnString &>(column).getDataAt(row_num), arena);
}

void SingleValueDataString::set(const SingleValueDataBase & other, Arena * arena)
{
    auto const & to = assert_cast<const Self &>(other);
    if (to.has())
        changeImpl(to.getStringView(), arena);
}

bool SingleValueDataString::setIfSmaller(const IColumn & column, size_t row_num, Arena * arena)
{
    if (!has() || assert_cast<const ColumnString &>(column).getDataAt(row_num) < getStringView())
    {
        set(column, row_num, arena);
        return true;
    }
    return false;
}

bool SingleValueDataString::setIfSmaller(const SingleValueDataBase & other, Arena * arena)
{
    auto const & to = assert_cast<const Self &>(other);
    if (to.has() && (!has() || to.getStringView() < getStringView()))
    {
        changeImpl(to.getStringView(), arena);
        return true;
    }
    return false;
}


bool SingleValueDataString::setIfGreater(const IColumn & column, size_t row_num, Arena * arena)
{
    if (!has() || assert_cast<const ColumnString &>(column).getDataAt(row_num) > getStringView())
    {
        set(column, row_num, arena);
        return true;
    }
    return false;
}

bool SingleValueDataString::setIfGreater(const SingleValueDataBase & other, Arena * arena)
{
    auto const & to = assert_cast<const Self &>(other);
    if (to.has() && (!has() || to.getStringView() > getStringView()))
    {
        changeImpl(to.getStringView(), arena);
        return true;
    }
    return false;
}

bool SingleValueDataString::wouldSetIfSmaller(const SingleValueDataBase & other) const
{
    auto const & to = assert_cast<const Self &>(other);
    return to.has() && (!has() || to.getStringView() < getStringView());
}

bool SingleValueDataString::wouldSetIfGreater(const SingleValueDataBase & other) const
{
    auto const & to = assert_cast<const Self &>(other);
    return to.has() && (!has() || to.getStringView() > getStringView());
}

/// Generic

template <bool holds_strings>
void SingleValueDataGenericImpl<holds_strings>::insertResultInto(IColumn & to, const DataTypePtr & type) const
{
    if (has())
        to.insert(value);
    else
        type->insertDefaultInto(to);
}

template <bool holds_strings>
void SingleValueDataGenericImpl<holds_strings>::write(WriteBuffer & buf, const ISerialization & serialization) const
{
    if (!value.isNull())
    {
        writeBinary(true, buf);
        serialization.serializeBinary(value, buf, getDefaultFormatSettings());
    }
    else
        writeBinary(false, buf);
}

template <bool holds_strings>
void SingleValueDataGenericImpl<holds_strings>::read(ReadBuffer & buf, const ISerialization & serialization, const DataTypePtr &, Arena *)
{
    bool is_not_null = false;
    readBinary(is_not_null, buf);

    if (is_not_null)
    {
        serialization.deserializeBinary(value, buf, getDefaultFormatSettings());
        if constexpr (holds_strings)
            checkMemoryLimitAfterStoringField();
    }
}

template <bool holds_strings>
bool SingleValueDataGenericImpl<holds_strings>::isEqualTo(const IColumn & column, size_t row_num) const
{
    return has() && value == column[row_num];
}

template <bool holds_strings>
bool SingleValueDataGenericImpl<holds_strings>::isEqualTo(const SingleValueDataBase & other) const
{
    auto const & to = assert_cast<const Self &>(other);
    return has() && to.has() && to.value == value;
}

template <bool holds_strings>
void SingleValueDataGenericImpl<holds_strings>::set(const IColumn & column, size_t row_num, Arena *)
{
    column.get(row_num, value);
    if constexpr (holds_strings)
        checkMemoryLimitAfterStoringField();
}

template <bool holds_strings>
void SingleValueDataGenericImpl<holds_strings>::set(const SingleValueDataBase & other, Arena *)
{
    auto const & to = assert_cast<const Self &>(other);
    if (other.has())
    {
        value = to.value;
        if constexpr (holds_strings)
            checkMemoryLimitAfterStoringField();
    }
}

namespace
{

/// Orders `Field`s like `IColumn::compareAt` does with `nan_null_direction_hint`: a `NULL` or a `NaN` is placed at the end
/// for the hint `1` and at the start for `-1`, also inside arrays, tuples and maps. `Field::operator<` is a single order
/// (`NULL` first, `NaN` last), so it cannot say that a `NULL` or `NaN` never wins, which `min` and `max` apply to the rows of one block.
int compareFieldsWithDirectionHint(const Field & lhs, const Field & rhs, int nan_null_direction_hint)
{
    if (lhs.isNull() || rhs.isNull())
    {
        if (lhs.isNull() && rhs.isNull())
            return 0;
        return lhs.isNull() ? nan_null_direction_hint : -nan_null_direction_hint;
    }

    if (lhs.getType() == rhs.getType())
    {
        auto compare_vectors = [&](const auto & lhs_elements, const auto & rhs_elements)
        {
            const size_t common_size = std::min(lhs_elements.size(), rhs_elements.size());
            for (size_t i = 0; i < common_size; ++i)
                if (int result = compareFieldsWithDirectionHint(lhs_elements[i], rhs_elements[i], nan_null_direction_hint); result != 0)
                    return result;
            if (lhs_elements.size() == rhs_elements.size())
                return 0;
            return lhs_elements.size() < rhs_elements.size() ? -1 : 1;
        };

        switch (lhs.getType())
        {
            case Field::Types::Float64:
            {
                const Float64 lhs_value = lhs.safeGet<Float64>();
                const Float64 rhs_value = rhs.safeGet<Float64>();
                if (std::isnan(lhs_value) || std::isnan(rhs_value))
                {
                    if (std::isnan(lhs_value) && std::isnan(rhs_value))
                        return 0;
                    return std::isnan(lhs_value) ? nan_null_direction_hint : -nan_null_direction_hint;
                }
                return lhs_value < rhs_value ? -1 : (rhs_value < lhs_value ? 1 : 0);
            }
            case Field::Types::Array:
                return compare_vectors(lhs.safeGet<Array>(), rhs.safeGet<Array>());
            case Field::Types::Tuple:
                return compare_vectors(lhs.safeGet<Tuple>(), rhs.safeGet<Tuple>());
            case Field::Types::Map:
                return compare_vectors(lhs.safeGet<Map>(), rhs.safeGet<Map>());
            default:
                break;
        }
    }

    if (lhs < rhs)
        return -1;
    return rhs < lhs ? 1 : 0;
}

/// The direction of `SingleValueDataBase::getSmallestIndex` and `getGreatestIndex`.
constexpr int NULL_NAN_LAST = 1;
constexpr int NULL_NAN_FIRST = -1;

}

template <bool holds_strings>
bool SingleValueDataGenericImpl<holds_strings>::setIfSmaller(const IColumn & column, size_t row_num, Arena * arena)
{
    if (!has())
    {
        set(column, row_num, arena);
        return true;
    }

    Field new_value;
    column.get(row_num, new_value);
    if (compareFieldsWithDirectionHint(new_value, value, NULL_NAN_LAST) < 0)
    {
        value = new_value;
        if constexpr (holds_strings)
            checkMemoryLimitAfterStoringField();
        return true;
    }
    return false;
}

template <bool holds_strings>
bool SingleValueDataGenericImpl<holds_strings>::setIfSmaller(const SingleValueDataBase & other, Arena *)
{
    auto const & to = assert_cast<const Self &>(other);
    if (to.has() && (!has() || compareFieldsWithDirectionHint(to.value, value, NULL_NAN_LAST) < 0))
    {
        value = to.value;
        if constexpr (holds_strings)
            checkMemoryLimitAfterStoringField();
        return true;
    }
    return false;
}

template <bool holds_strings>
bool SingleValueDataGenericImpl<holds_strings>::setIfGreater(const IColumn & column, size_t row_num, Arena * arena)
{
    if (!has())
    {
        set(column, row_num, arena);
        return true;
    }

    Field new_value;
    column.get(row_num, new_value);
    if (compareFieldsWithDirectionHint(new_value, value, NULL_NAN_FIRST) > 0)
    {
        value = new_value;
        if constexpr (holds_strings)
            checkMemoryLimitAfterStoringField();
        return true;
    }
    return false;
}

template <bool holds_strings>
bool SingleValueDataGenericImpl<holds_strings>::setIfGreater(const SingleValueDataBase & other, Arena *)
{
    auto const & to = assert_cast<const Self &>(other);
    if (to.has() && (!has() || compareFieldsWithDirectionHint(to.value, value, NULL_NAN_FIRST) > 0))
    {
        value = to.value;
        if constexpr (holds_strings)
            checkMemoryLimitAfterStoringField();
        return true;
    }
    return false;
}

template <bool holds_strings>
bool SingleValueDataGenericImpl<holds_strings>::wouldSetIfSmaller(const SingleValueDataBase & other) const
{
    auto const & to = assert_cast<const Self &>(other);
    return to.has() && (!has() || compareFieldsWithDirectionHint(to.value, value, NULL_NAN_LAST) < 0);
}

template <bool holds_strings>
bool SingleValueDataGenericImpl<holds_strings>::wouldSetIfGreater(const SingleValueDataBase & other) const
{
    auto const & to = assert_cast<const Self &>(other);
    return to.has() && (!has() || compareFieldsWithDirectionHint(to.value, value, NULL_NAN_FIRST) > 0);
}

template struct SingleValueDataGenericImpl<false>;
template struct SingleValueDataGenericImpl<true>;

/// GenericWithColumn

void SingleValueDataGenericWithColumn::insertResultInto(IColumn & to, const DataTypePtr & type) const
{
    if (has())
        to.insertFrom(*value, 0);
    else
        type->insertDefaultInto(to);
}

void SingleValueDataGenericWithColumn::write(WriteBuffer & buf, const ISerialization & serialization) const
{
    if (value)
    {
        writeBinary(true, buf);
        serialization.serializeBinary(*value, 0, buf, getDefaultFormatSettings());
    }
    else
        writeBinary(false, buf);
}

void SingleValueDataGenericWithColumn::read(ReadBuffer & buf, const ISerialization & serialization, const DataTypePtr & type, Arena *)
{
    bool is_not_null = false;
    readBinary(is_not_null, buf);

    if (is_not_null)
    {
        auto new_value = type->createColumn();
        new_value->reserve(1);
        serialization.deserializeBinary(*new_value, buf, getDefaultFormatSettings());
        value = std::move(new_value);
    }
}

bool SingleValueDataGenericWithColumn::isEqualTo(const IColumn & column, size_t row_num) const
{
    return has() && !column.compareAt(row_num, 0, *value, -1);
}

bool SingleValueDataGenericWithColumn::isEqualTo(const SingleValueDataBase & other) const
{
    auto const & to = assert_cast<const Self &>(other);
    return has() && to.has() && !to.value->compareAt(0, 0, *value, -1);
}

void SingleValueDataGenericWithColumn::set(const IColumn & column, size_t row_num, Arena *)
{
    auto new_value = column.cloneEmpty();
    new_value->reserve(1);
    new_value->insertFrom(column, row_num);
    value = removeSpecialRepresentations(std::move(new_value));
}

void SingleValueDataGenericWithColumn::set(const SingleValueDataBase & other, Arena *)
{
    auto const & to = assert_cast<const Self &>(other);
    if (other.has())
        value = to.value;
}

bool SingleValueDataGenericWithColumn::setIfSmaller(const IColumn & column, size_t row_num, Arena * arena)
{
    if (!has())
    {
        set(column, row_num, arena);
        return true;
    }

    if (column.compareAt(row_num, 0, *value, -1) < 0)
    {
        set(column, row_num, arena);
        return true;
    }
    return false;
}

bool SingleValueDataGenericWithColumn::setIfSmaller(const SingleValueDataBase & other, Arena *)
{
    auto const & to = assert_cast<const Self &>(other);
    if (to.has() && (!has() || to.value->compareAt(0, 0, *value, -1) < 0))
    {
        value = to.value;
        return true;
    }
    return false;
}

bool SingleValueDataGenericWithColumn::setIfGreater(const IColumn & column, size_t row_num, Arena * arena)
{
    if (!has())
    {
        set(column, row_num, arena);
        return true;
    }

    if (column.compareAt(row_num, 0, *value, -1) > 0)
    {
        set(column, row_num, arena);
        return true;
    }
    return false;
}

bool SingleValueDataGenericWithColumn::setIfGreater(const SingleValueDataBase & other, Arena *)
{
    auto const & to = assert_cast<const Self &>(other);
    if (to.has() && (!has() || to.value->compareAt(0, 0, *value, -1) > 0))
    {
        value = to.value;
        return true;
    }
    return false;
}

bool SingleValueDataGenericWithColumn::wouldSetIfSmaller(const SingleValueDataBase & other) const
{
    auto const & to = assert_cast<const Self &>(other);
    return to.has() && (!has() || to.value->compareAt(0, 0, *value, -1) < 0);
}

bool SingleValueDataGenericWithColumn::wouldSetIfGreater(const SingleValueDataBase & other) const
{
    auto const & to = assert_cast<const Self &>(other);
    return to.has() && (!has() || to.value->compareAt(0, 0, *value, -1) > 0);
}

void SingleValueReference::insertResultInto(DB::IColumn & to, const DataTypePtr &) const
{
    if (has())
        to.insertFrom(*column_ref, row_number);
    else
        assert_cast<ColumnString &>(to).insertDefault();
}

void SingleValueReference::write(WriteBuffer & /*buf*/, const ISerialization & /*serialization*/) const
{
    /// Not support
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "SingleValueReference::write is not implemented");
}

void SingleValueReference::read(ReadBuffer & /*buf*/, const ISerialization & /*serialization*/, const DataTypePtr & /*type*/, Arena * /*arena*/)
{
    /// Not support
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "SingleValueReference::read is not implemented");
}

bool SingleValueReference::isEqualTo(const DB::IColumn & column, size_t row_num) const
{
    return has()
        && column_ref->compareAt(row_number, row_num, column, -1) == 0;
}

bool SingleValueReference::isEqualTo(const SingleValueDataBase & /*other*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "SingleValueReference::isEqualTo is not implemented");
}

void SingleValueReference::set(const IColumn & column, size_t row_num, Arena * /*arena*/)
{
    column_ref.reset();
    column_ref = column.getPtr();
    row_number = row_num;
}

void SingleValueReference::set(const SingleValueDataBase & /*other*/, Arena * /*arena*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "SingleValueDataString::set is not implemented");
}

bool SingleValueReference::setIfSmaller(const IColumn & column, size_t row_num, Arena * arena)
{
    if (!has()
        || column_ref->compareAt(row_number, row_num, column, -1) > 0)
    {
        set(column, row_num, arena);
        return true;
    }
    return false;
}

bool SingleValueReference::setIfSmaller(const SingleValueDataBase & /*other*/, Arena * /*arena*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "SingleValueReference::setIfSmaller is not implemented");
}


bool SingleValueReference::setIfGreater(const IColumn & column, size_t row_num, Arena * arena)
{
    if (!has()
        || column_ref->compareAt(row_number, row_num, column, -1) < 0)
    {
        set(column, row_num, arena);
        return true;
    }
    return false;
}

bool SingleValueReference::setIfGreater(const SingleValueDataBase & /*other*/, Arena * /*arena*/)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "SingleValueReference::setIfGreater is not implemented");
}

bool SingleValueReference::wouldSetIfSmaller(const SingleValueDataBase & /*other*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "SingleValueReference::wouldSetIfSmaller is not implemented");
}

bool SingleValueReference::wouldSetIfGreater(const SingleValueDataBase & /*other*/) const
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "SingleValueReference::wouldSetIfGreater is not implemented");
}

namespace
{

/// Variant, Dynamic and Object types doesn't work well with Field
/// because they can store values of different data types in a single column.
bool needsColumnForValueData(const IDataType & type)
{
    return isVariant(type) || isDynamic(type) || isObject(type);
}

bool mayHoldStringsInField(const IDataType & type)
{
    WhichDataType which(type);
    return !type.isValueRepresentedByNumber() && !which.isNullable() && !which.isArray() && !which.isTuple() && !which.isMap();
}

}

bool canUseFieldForValueData(const DataTypePtr & value_type)
{
    return !anyInTypeTree(*value_type, needsColumnForValueData);
}

bool singleValueTypeHoldsStrings(const DataTypePtr & value_type)
{
    return anyInTypeTree(*value_type, mayHoldStringsInField);
}

void checkMemoryLimitAfterStoringField()
{
    static constexpr UInt64 check_every_bytes = 1024 * 1024;
    /// The parent of a thread's tracker changes when the thread serves another query or under `MemoryTrackerSwitcher`.
    static thread_local const MemoryTracker * checked_parent = nullptr;
    static thread_local Int64 checked_amount = 0;

    ThreadStatus * thread = current_thread;
    if (!thread) [[unlikely]]
        return;

    const MemoryTracker * parent = thread->memory_tracker.getParent();
    const Int64 amount = thread->memory_tracker.get();
    if (parent == checked_parent && static_cast<UInt64>(amount - checked_amount) < check_every_bytes) [[likely]]
        return;

    checked_parent = parent;
    checked_amount = amount;
    CurrentMemoryTracker::check();
}

void generateSingleValueFromType(const DataTypePtr & type, SingleValueDataBaseMemoryBlock & data)
{
    auto idx = type->getTypeId();
#define DISPATCH(TYPE) \
    if (idx == TypeIndex::TYPE) \
    { \
        static_assert(sizeof(SingleValueDataNumeric<TYPE>) <= sizeof(SingleValueDataBaseMemoryBlock::memory)); \
        static_assert(alignof(SingleValueDataNumeric<TYPE>) <= alignof(SingleValueDataBaseMemoryBlock)); \
        new (&data.memory) SingleValueDataNumeric<TYPE>; \
        return; \
    }

    FOR_SINGLE_VALUE_NUMERIC_TYPES(DISPATCH)
#undef DISPATCH

    if (idx == TypeIndex::Date)
    {
        static_assert(sizeof(SingleValueDataNumeric<DataTypeDate::FieldType>) <= sizeof(SingleValueDataBaseMemoryBlock::memory));
        static_assert(alignof(SingleValueDataNumeric<DataTypeDate::FieldType>) <= alignof(SingleValueDataBaseMemoryBlock));
        new (&data.memory) SingleValueDataNumeric<DataTypeDate::FieldType>;
        return;
    }
    if (idx == TypeIndex::DateTime)
    {
        static_assert(sizeof(SingleValueDataNumeric<DataTypeDateTime::FieldType>) <= sizeof(SingleValueDataBaseMemoryBlock::memory));
        static_assert(alignof(SingleValueDataNumeric<DataTypeDateTime::FieldType>) <= alignof(SingleValueDataBaseMemoryBlock));
        new (&data.memory) SingleValueDataNumeric<DataTypeDateTime::FieldType>;
        return;
    }
    if (idx == TypeIndex::String)
    {
        static_assert(sizeof(SingleValueDataString) <= sizeof(SingleValueDataBaseMemoryBlock::memory));
        static_assert(alignof(SingleValueDataString) <= alignof(SingleValueDataBaseMemoryBlock));
        new (&data.memory) SingleValueDataString;
        return;
    }

    /// One walk for both decisions: this runs for every new state.
    bool holds_strings = false;
    const bool needs_column = anyInTypeTree(*type, [&holds_strings](const IDataType & node)
    {
        holds_strings = holds_strings || mayHoldStringsInField(node);
        return needsColumnForValueData(node);
    });
    if (!needs_column)
    {
        static_assert(sizeof(SingleValueDataGeneric) <= sizeof(SingleValueDataBaseMemoryBlock::memory));
        static_assert(alignof(SingleValueDataGeneric) <= alignof(SingleValueDataBaseMemoryBlock));
        static_assert(sizeof(SingleValueDataGenericWithStrings) <= sizeof(SingleValueDataBaseMemoryBlock::memory));
        static_assert(alignof(SingleValueDataGenericWithStrings) <= alignof(SingleValueDataBaseMemoryBlock));
        if (holds_strings)
            new (&data.memory) SingleValueDataGenericWithStrings;
        else
            new (&data.memory) SingleValueDataGeneric;
        return;
    }

    static_assert(sizeof(SingleValueDataGenericWithColumn) <= sizeof(SingleValueDataBaseMemoryBlock::memory));
    static_assert(alignof(SingleValueDataGenericWithColumn) <= alignof(SingleValueDataBaseMemoryBlock));
    new (&data.memory) SingleValueDataGenericWithColumn;
}

bool singleValueTypeIsTotallyOrdered(const DataTypePtr & type)
{
    const auto value_type = removeLowCardinality(type);
    const WhichDataType which(value_type);
    return !which.isFloat() && (value_type->isValueRepresentedByNumber() || which.isStringOrFixedString());
}

bool singleValueTypeAllocatesMemoryInArena(TypeIndex idx)
{
    return idx == TypeIndex::String;
}
}
