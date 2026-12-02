#include <Columns/ColumnVector.h>

#include <base/defines.h>
#include <base/bit_cast.h>
#include <base/scope_guard.h>
#include <base/sort.h>
#include <base/unaligned.h>
#include <Columns/ColumnCompressed.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnConst.h>
#include <Columns/MaskOperations.h>
#include <Columns/RadixSortHelper.h>
#include <Columns/findEqualRangeEndAssumeSorted.h>
#include <Core/AccurateComparison.h>
#include <IO/WriteHelpers.h>
#include <Common/Arena.h>
#include <Common/Exception.h>
#include <Common/FieldVisitorToString.h>
#include <Common/HashTable/Hash.h>
#include <Common/HashTable/StringHashSet.h>
#include <Common/NaNUtils.h>
#include <Common/RadixSort.h>
#include <Common/SipHash.h>
#include <Common/TargetSpecific.h>
#include <Common/transformEndianness.h>
#include <Common/assert_cast.h>
#include <Common/findExtreme.h>
#include <Common/iota.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>

#include <array>
#include <bit>
#include <cmath>
#include <cstring>
#include <utility>

#include "config.h"

#if USE_X86_64_MULTITARGET_CODE || defined(__SSSE3__)
#    include <immintrin.h>
#endif

#if defined(__aarch64__) && defined(__ARM_NEON)
#    include <arm_neon.h>
#endif

#if USE_EMBEDDED_COMPILER
#include <DataTypes/Native.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int SIZES_OF_COLUMNS_DOESNT_MATCH;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

template <typename T>
void ColumnVector<T>::deserializeAndInsertFromArena(ReadBuffer & in, const IColumn::SerializationSettings *)
{
    T element{};
    readBinaryLittleEndian<T>(element, in);
    data.emplace_back(std::move(element));
}

template <typename T>
void ColumnVector<T>::updateHashWithValue(size_t n, SipHash & hash) const
{
    hash.update(data[n]);
}

template <typename T>
void ColumnVector<T>::updateHashWithValueRange(size_t begin, size_t end, SipHash & hash) const
{
    hash.update(reinterpret_cast<const char *>(&data[begin]), (end - begin) * sizeof(T));
}

/// Finalized per-row CRC32C hash of a value of type T (seeded with `WEAK_HASH32_INITIAL_VALUE`).
template <typename T>
static inline UInt32 weakHashValue32(T v) noexcept
{
    /// `BFloat16` is a 16-bit float but is NOT a `std::is_floating_point` type; hash its raw bits.
    if constexpr (std::is_same_v<T, BFloat16>)
        return static_cast<UInt32>(hashCRC32(v.raw(), WEAK_HASH32_INITIAL_VALUE));
    else
        return static_cast<UInt32>(hashCRC32(v, WEAK_HASH32_INITIAL_VALUE));
}

template <typename T>
void ColumnVector<T>::computeHashInto(size_t row_begin, size_t row_end, UInt32 * hash_out, bool initial) const
{
    /// CRC32C is a hardware dependency chain with no packed form, so SIMD multi-versioning
    /// would not vectorise; keep a plain scalar loop. See IColumn::computeHashInto.
    const T * src = data.data() + row_begin;
    const size_t n = row_end - row_begin;
    if (initial)
        for (size_t i = 0; i < n; ++i)
            hash_out[i] = weakHashValue32(src[i]);
    else
        for (size_t i = 0; i < n; ++i)
            hash_out[i] = combineWeakHash32(weakHashValue32(src[i]), hash_out[i]);
}

template <typename T>
void ColumnVector<T>::updateHashFast(SipHash & hash) const
{
    hash.update(reinterpret_cast<const char *>(data.data()), size() * sizeof(data[0]));
}

template <typename T>
struct ColumnVector<T>::less
{
    const Self & parent;
    int nan_direction_hint;
    less(const Self & parent_, int nan_direction_hint_) : parent(parent_), nan_direction_hint(nan_direction_hint_) {}
    bool operator()(size_t lhs, size_t rhs) const { return CompareHelper<T>::less(parent.data[lhs], parent.data[rhs], nan_direction_hint); }
};

template <typename T>
struct ColumnVector<T>::less_stable
{
    const Self & parent;
    int nan_direction_hint;
    less_stable(const Self & parent_, int nan_direction_hint_) : parent(parent_), nan_direction_hint(nan_direction_hint_) {}
    bool operator()(size_t lhs, size_t rhs) const
    {
        if (unlikely(parent.data[lhs] == parent.data[rhs]))
            return lhs < rhs;

        if constexpr (is_floating_point<T>)
        {
            if (unlikely(isNaN(parent.data[lhs]) && isNaN(parent.data[rhs])))
            {
                return lhs < rhs;
            }
        }

        return CompareHelper<T>::less(parent.data[lhs], parent.data[rhs], nan_direction_hint);
    }
};

template <typename T>
struct ColumnVector<T>::greater
{
    const Self & parent;
    int nan_direction_hint;
    greater(const Self & parent_, int nan_direction_hint_) : parent(parent_), nan_direction_hint(nan_direction_hint_) {}
    bool operator()(size_t lhs, size_t rhs) const { return CompareHelper<T>::greater(parent.data[lhs], parent.data[rhs], nan_direction_hint); }
};

template <typename T>
struct ColumnVector<T>::greater_stable
{
    const Self & parent;
    int nan_direction_hint;
    greater_stable(const Self & parent_, int nan_direction_hint_) : parent(parent_), nan_direction_hint(nan_direction_hint_) {}
    bool operator()(size_t lhs, size_t rhs) const
    {
        if (unlikely(parent.data[lhs] == parent.data[rhs]))
            return lhs < rhs;

        if constexpr (is_floating_point<T>)
        {
            if (unlikely(isNaN(parent.data[lhs]) && isNaN(parent.data[rhs])))
            {
                return lhs < rhs;
            }
        }

        return CompareHelper<T>::greater(parent.data[lhs], parent.data[rhs], nan_direction_hint);
    }
};

template <typename T>
struct ColumnVector<T>::equals
{
    const Self & parent;
    int nan_direction_hint;
    equals(const Self & parent_, int nan_direction_hint_) : parent(parent_), nan_direction_hint(nan_direction_hint_) {}
    bool operator()(size_t lhs, size_t rhs) const { return CompareHelper<T>::equals(parent.data[lhs], parent.data[rhs], nan_direction_hint); }
};

/// Radix sort treats all positive NaNs to be greater than all numbers.
/// And all negative NaNs to be lower that all numbers.
/// Standard is not specifying which sign NaN should have, so after sort NaNs can
/// be grouped on any side of the array or on both.
/// Move all NaNs to the requested part of result.
template <typename T>
void moveNanToRequestedSide(
    typename ColumnVector<T>::Permutation::iterator begin,
    typename ColumnVector<T>::Permutation::iterator end,
    const typename ColumnVector<T>::Container & data,
    size_t data_size,
    bool reverse,
    int nan_direction_hint
)
{
    const auto is_nulls_last = ((nan_direction_hint > 0) != reverse);
    size_t nans_to_move = 0;

    for (size_t i = 0; i < data_size; ++i)
    {
        if (isNaN(data[begin[is_nulls_last ? i : data_size - 1 - i]]))
            ++nans_to_move;
        else
            break;
    }

    if (nans_to_move)
        std::rotate(begin, begin + (is_nulls_last ? nans_to_move : data_size - nans_to_move), end);
}

#if USE_EMBEDDED_COMPILER

template <typename T>
bool ColumnVector<T>::isComparatorCompilable() const
{
    /// TODO: for std::is_floating_point_v<T> we need implement is_nan in LLVM IR.
    return std::is_integral_v<T>;
}

template <typename T>
llvm::Value * ColumnVector<T>::compileComparator(llvm::IRBuilderBase & builder, llvm::Value * lhs, llvm::Value * rhs, llvm::Value *) const
{
    if constexpr (std::is_integral_v<T>)
        return compileIntegerComparator(builder, lhs, rhs, std::is_signed_v<T>);
    else
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Method compileComparator is not supported for type {}", TypeName<T>);
}

#endif

/// clang 23 folds the `Int8` truncation of the three-way compare into a `ucmp`/`scmp` intrinsic with an `Int8` result
/// (llvm/llvm-project#196847), and the x86 backend scalarizes that form for 32- and 64-bit operands because integer
/// promotion of `ucmp`/`scmp` was reverted (llvm/llvm-project#204978): the loop below turned into a `cmp`/`sbb` per row
/// instead of a `vpcmp` per vector. Combining the `int` compare result with a value the compiler cannot see through
/// keeps the truncation separate from the compare and restores the vectorized lowering on every x86 level.
static volatile int compare_results_opaque_zero = 0;

MULTITARGET_FUNCTION_X86_V4(
MULTITARGET_FUNCTION_HEADER(
template <typename T>
void), compareColumnImpl, MULTITARGET_FUNCTION_BODY((
    const typename ColumnVector<T>::Container & data,
    T value,
    PaddedPODArray<Int8> & compare_results,
    int direction,
    int nan_direction_hint)
{
    auto * result_data = compare_results.data();
    size_t num_rows = data.size();
    const int opaque_zero = compare_results_opaque_zero;
    /// 2 independent loops, otherwise the compiler does not vectorize it
    if (direction < 0)
    {
        for (size_t row = 0; row < num_rows; row++)
            result_data[row] = static_cast<Int8>(CompareHelper<T>::compare(value, data[row], nan_direction_hint) | opaque_zero);
    }
    else
    {
        for (size_t row = 0; row < num_rows; row++)
            result_data[row] = static_cast<Int8>(CompareHelper<T>::compare(data[row], value, nan_direction_hint) | opaque_zero);
    }
})
)

template <typename T>
void ColumnVector<T>::compareColumn(
    const IColumn & rhs,
    size_t rhs_row_num,
    PaddedPODArray<UInt64> * row_indexes,
    PaddedPODArray<Int8> & compare_results,
    int direction,
    int nan_direction_hint) const
{
    size_t num_rows = size();
    if (compare_results.empty())
        compare_results.resize(num_rows);
    else if (compare_results.size() != num_rows)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Size of compare_results: {} doesn't match rows_num: {}", compare_results.size(), num_rows);

    const auto & rhs_derived = static_cast<const ColumnVector<T> &>(rhs);
    T value = rhs_derived.data[rhs_row_num];

    /// We don't push the row_indexes part into compareColumnImpl because the code is not vectorized as-is, as it needs to
    /// jump over the different indices to compare them
    /// It could be rewritten to allow vectorization by reading all memory and then discarding results not in row_indexes
    /// but I did not expect it to be worth the risk
    if (row_indexes)
    {
        auto * result_data = compare_results.data();
        UInt64 * next_index = row_indexes->data();
        if (direction < 0)
        {
            for (auto row : *row_indexes)
            {
                result_data[row] = static_cast<Int8>(CompareHelper<T>::compare(value, data[row], nan_direction_hint));
                if (result_data[row] == 0)
                {
                    *next_index = row;
                    ++next_index;
                }
            }
        }
        else
        {
            for (auto row : *row_indexes)
            {
                result_data[row] = static_cast<Int8>(CompareHelper<T>::compare(data[row], value, nan_direction_hint));
                if (result_data[row] == 0)
                {
                    *next_index = row;
                    ++next_index;
                }
            }
        }

        size_t equal_row_indexes_size = next_index - row_indexes->data();
        row_indexes->resize(equal_row_indexes_size);
        return;
    }

#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_v4))
    {
        compareColumnImpl_x86_64_v4<T>(data, value, compare_results, direction, nan_direction_hint);
        return;
    }
#endif
    compareColumnImpl<T>(data, value, compare_results, direction, nan_direction_hint);
}

MULTITARGET_FUNCTION_X86_V4(
MULTITARGET_FUNCTION_HEADER(
template <typename T>
size_t), findFirstNotEqualImpl, MULTITARGET_FUNCTION_BODY((
    const T * data,
    size_t begin,
    size_t end,
    T ref,
    int nan_direction_hint)
{
    size_t i = begin;

    /// Scan fixed-size blocks without an early exit so the comparison vectorizes; only when a block
    /// contains the boundary do we locate it with a scalar pass (at most once, at the run end).
    static constexpr size_t block = 16;
    for (; i + block <= end; i += block)
    {
        UInt8 any_not_equal = 0;
        for (size_t k = 0; k < block; ++k)
            any_not_equal |= static_cast<UInt8>(!CompareHelper<T>::equals(data[i + k], ref, nan_direction_hint));
        if (any_not_equal)
        {
            for (size_t k = 0; k < block; ++k)
                if (!CompareHelper<T>::equals(data[i + k], ref, nan_direction_hint))
                    return i + k;
        }
    }

    /// The tail of the array that doesn't fit into a full block.
    for (; i < end; ++i)
        if (!CompareHelper<T>::equals(data[i], ref, nan_direction_hint))
            return i;
    return end;
})
)

template <typename T>
static size_t getEqualRangeEndAssumeSortedImpl(const T * d, size_t begin, size_t end, int nan_direction_hint)
{
    /// An empty range contains no run, so its end is `begin`.
    if (begin >= end)
        return begin;

    const T ref = d[begin];

    /// Resolve a run of length one with a single comparison. This is the common case for
    /// high-cardinality keys, where it avoids the fixed cost of the vectorized block scan below.
    if (begin + 1 < end && !CompareHelper<T>::equals(d[begin + 1], ref, nan_direction_hint))
        return begin + 1;

    /// First scan a window linearly, which resolves short runs cheaply. The scan compares whole blocks
    /// without an early exit so it vectorizes, making the per-row cost so small that the window can be
    /// much longer than the linear probes of the scalar overloads.
    static constexpr size_t window = 256;
    size_t window_end = std::min(begin + window, end);

    size_t hit = 0;
#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_v4))
        hit = findFirstNotEqualImpl_x86_64_v4<T>(d, begin, window_end, ref, nan_direction_hint);
    else
#endif
        hit = findFirstNotEqualImpl<T>(d, begin, window_end, ref, nan_direction_hint);

    if (hit < window_end)
        return hit;
    if (window_end == end)
        return end;

    /// Gallop forward with an exponentially growing step to bracket the run end between `lo` (still
    /// equal, as established by the earlier linear scan) and `hi` (the first probe past it).
    size_t lo = window_end; /// rows in [begin, lo) all equal the value at `begin`
    size_t hi = end;
    size_t step = window;
    while (lo < end)
    {
        size_t probe = std::min(lo + step, end);
        if (CompareHelper<T>::equals(d[probe - 1], ref, nan_direction_hint))
        {
            lo = probe;
            if (probe == end)
                return end;
            step <<= 1;
        }
        else
        {
            hi = probe;
            break;
        }
    }

    /// Binary-search the bracketed range `[lo, hi)` for the first position that is not equal; that is the run end.
    /// `lo` is known from the gallop to equal the value at `begin`.
    while (lo < hi)
    {
        size_t mid = lo + (hi - lo) / 2;
        if (CompareHelper<T>::equals(d[mid], ref, nan_direction_hint))
            lo = mid + 1;
        else
            hi = mid;
    }
    return lo;
}

template <typename T>
size_t ColumnVector<T>::getEqualRangeEndAssumeSorted(size_t begin, size_t end, int nan_direction_hint) const
{
    const T * d = data.data();
    const size_t run_end = getEqualRangeEndAssumeSortedImpl<T>(d, begin, end, nan_direction_hint);
    checkEqualRangeEndAssumeSorted(
        begin, end, run_end, [&](size_t i) { return CompareHelper<T>::equals(d[i], d[begin], nan_direction_hint); });
    return run_end;
}

template <typename T>
Int64 ColumnVector<T>::compareTrackAt(size_t n, size_t m, const IColumn & rhs_, int nan_direction_hint) const
{
    const auto & rhs = assert_cast<const Self &>(rhs_);
    const T * lhs_data = data.data();
    const T * rhs_data = rhs.data.data();
    const T lhs_value = lhs_data[n];
    const T rhs_value = rhs_data[m];
    static constexpr size_t linear_probe = 16;

    return compareTrackAtImpl(
        CompareHelper<T>::compare(lhs_value, rhs_value, nan_direction_hint),
        n, m, data.size(), rhs.data.size(), linear_probe,
        [&](size_t row) { return CompareHelper<T>::less(lhs_data[row], rhs_value, nan_direction_hint); },
        [&](size_t row) { return CompareHelper<T>::greater(lhs_value, rhs_data[row], nan_direction_hint); });
}

template <typename T>
void ColumnVector<T>::getPermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                    size_t limit, int nan_direction_hint, IColumn::Permutation & res) const
{
    size_t data_size = data.size();
    res.resize_exact(data_size);

    if (data_size == 0)
        return;

    if (limit >= data_size)
        limit = 0;

    iota(res.data(), data_size, IColumn::Permutation::value_type(0));

    if constexpr (has_find_extreme_index_implementation<T>)
    {
        /// For floating point, findExtremeMinIndex/MaxIndex skip NaN (NaN is always last).
        /// This matches the standard nan_direction_hint convention: ASC with hint >= 0, DESC with hint <= 0.
        const bool nan_direction_ok = !is_floating_point<T>
            || (direction == IColumn::PermutationSortDirection::Ascending && nan_direction_hint >= 0)
            || (direction == IColumn::PermutationSortDirection::Descending && nan_direction_hint <= 0);
        if ((limit == 1) && (stability == IColumn::PermutationSortStability::Unstable) && nan_direction_ok)
        {
            std::optional<size_t> index;
            if (direction == IColumn::PermutationSortDirection::Ascending)
                index = findExtremeMinIndex(data.data(), 0, data.size());
            else
                index = findExtremeMaxIndex(data.data(), 0, data.size());
            if (index)
            {
                res.data()[0] = *index;
                return;
            }
        }
    }

    if constexpr (is_arithmetic_v<T> && !is_big_int_v<T>)
    {
        if (!limit)
        {
            /// A case for radix sort
            /// LSD RadixSort is stable

            bool reverse = direction == IColumn::PermutationSortDirection::Descending;
            bool ascending = direction == IColumn::PermutationSortDirection::Ascending;
            bool sort_is_stable = stability == IColumn::PermutationSortStability::Stable;

            /// TODO: LSD RadixSort is currently not stable if direction is descending, or value is floating point
            bool use_radix_sort = (sort_is_stable && ascending && !is_floating_point<T>) || !sort_is_stable;

            /// Thresholds on size. Lower threshold is arbitrary. Upper threshold is chosen by the type for histogram counters.
            if (data_size >= 256 && data_size <= std::numeric_limits<UInt32>::max() && use_radix_sort)
            {
                bool try_sort = false;

                if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
                    try_sort = trySort(res.begin(), res.end(), less(*this, nan_direction_hint));
                else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
                    try_sort = trySort(res.begin(), res.end(), less_stable(*this, nan_direction_hint));
                else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
                    try_sort = trySort(res.begin(), res.end(), greater(*this, nan_direction_hint));
                else
                    try_sort = trySort(res.begin(), res.end(), greater_stable(*this, nan_direction_hint));

                if (try_sort)
                    return;

                PaddedPODArray<ValueWithIndex<T>> pairs(data_size);
                for (UInt32 i = 0; i < static_cast<UInt32>(data_size); ++i)
                    pairs[i] = {data[i], i};

                RadixSort<RadixSortTraits<T>>::executeLSD(pairs.data(), data_size, reverse, res.data());
                if constexpr (is_floating_point<T>)
                    moveNanToRequestedSide<T>(res.begin(), res.end(), data, data_size, reverse, nan_direction_hint);

                return;
            }
        }
    }

    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
        this->getPermutationImpl(limit, res, less(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
        this->getPermutationImpl(limit, res, less_stable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
        this->getPermutationImpl(limit, res, greater(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
    else
        this->getPermutationImpl(limit, res, greater_stable(*this, nan_direction_hint), DefaultSort(), DefaultPartialSort());
}

template <typename T>
void ColumnVector<T>::updatePermutation(IColumn::PermutationSortDirection direction, IColumn::PermutationSortStability stability,
                                    size_t limit, int nan_direction_hint, IColumn::Permutation & res, EqualRanges & equal_ranges) const
{
    auto sort = [&](auto begin, auto end, auto pred)
    {
        bool reverse = direction == IColumn::PermutationSortDirection::Descending;
        bool ascending = direction == IColumn::PermutationSortDirection::Ascending;
        bool sort_is_stable = stability == IColumn::PermutationSortStability::Stable;

        /// A case for radix sort
        if constexpr (is_arithmetic_v<T> && !is_big_int_v<T>)
        {
            /// TODO: LSD RadixSort is currently not stable if direction is descending, or value is floating point
            bool use_radix_sort = (sort_is_stable && ascending && !is_floating_point<T>) || !sort_is_stable;
            size_t range_size = end - begin;

            /// Thresholds on size. Lower threshold is arbitrary. Upper threshold is chosen by the type for histogram counters.
            if (range_size >= 256 && range_size <= std::numeric_limits<UInt32>::max() && use_radix_sort)
            {
                /// `trySort` can reorder equal values even when it returns false.
                /// Stable radix sorting must preserve the incoming order within equal ranges.
                if (!sort_is_stable && trySort(begin, end, pred))
                    return;

                PaddedPODArray<ValueWithIndex<T>> pairs(range_size);
                size_t index = 0;

                for (auto * it = begin; it != end; ++it)
                {
                    pairs[index] = {data[*it], static_cast<UInt32>(*it)};
                    ++index;
                }

                RadixSort<RadixSortTraits<T>>::executeLSD(pairs.data(), range_size, reverse, begin);
                if constexpr (is_floating_point<T>)
                    moveNanToRequestedSide<T>(begin, end, data, range_size, reverse, nan_direction_hint);

                return;
            }
        }

        ::sort(begin, end, pred);
    };
    auto partial_sort = [](auto begin, auto mid, auto end, auto pred) { ::partial_sort(begin, mid, end, pred); };

    if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Unstable)
    {
        this->updatePermutationImpl(
            limit, res, equal_ranges,
            less(*this, nan_direction_hint),
            equals(*this, nan_direction_hint),
            sort, partial_sort);
    }
    else if (direction == IColumn::PermutationSortDirection::Ascending && stability == IColumn::PermutationSortStability::Stable)
    {
        this->updatePermutationImpl(
            limit, res, equal_ranges,
            less_stable(*this, nan_direction_hint),
            equals(*this, nan_direction_hint),
            sort, partial_sort);
    }
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Unstable)
    {
        this->updatePermutationImpl(
            limit, res, equal_ranges,
            greater(*this, nan_direction_hint),
            equals(*this, nan_direction_hint),
            sort, partial_sort);
    }
    else if (direction == IColumn::PermutationSortDirection::Descending && stability == IColumn::PermutationSortStability::Stable)
    {
        this->updatePermutationImpl(
            limit, res, equal_ranges,
            greater_stable(*this, nan_direction_hint),
            equals(*this, nan_direction_hint),
            sort, partial_sort);
    }
}

template<typename T>
size_t ColumnVector<T>::estimateCardinalityInPermutedRange(const IColumn::Permutation & permutation, const EqualRange & equal_range) const
{
    const size_t range_size = equal_range.size();
    if (range_size <= 1)
        return range_size;

    /// TODO use sampling if the range is too large (e.g. 16k elements, but configurable)
    StringHashSet elements;
    bool inserted = false;
    for (size_t i = equal_range.from; i < equal_range.to; ++i)
    {
        size_t permuted_i = permutation[i];
        std::string_view value = getDataAt(permuted_i);
        elements.emplace(value, inserted);
    }
    return elements.size();
}

template <typename T>
MutableColumnPtr ColumnVector<T>::cloneResized(size_t size) const
{
    auto res = this->create(size);

    if (size > 0)
    {
        auto & new_col = static_cast<Self &>(*res);
        new_col.data.resize_exact(size);

        size_t count = std::min(this->size(), size);
        memcpy(new_col.data.data(), data.data(), count * sizeof(data[0]));

        if (size > count)
            memset(static_cast<void *>(&new_col.data[count]), 0, (size - count) * sizeof(ValueType));
    }

    return res;
}

template <typename T>
void ColumnVector<T>::getValueNameImpl(WriteBufferFromOwnString & name_buf, size_t n, const IColumn::Options & options) const
{
    chassert(n < data.size()); /// This assert is more strict than the corresponding assert inside PODArray.
    if (options.notFull(name_buf))
        name_buf << FieldVisitorToString()(castToNearestFieldType(data[n]));
}

template <typename T>
UInt64 ColumnVector<T>::get64(size_t n [[maybe_unused]]) const
{
    if constexpr (is_arithmetic_v<T>)
        return bit_cast<UInt64>(data[n]);
    else
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot get the value of {} as UInt64", TypeName<T>);
}

template <typename T>
inline Float64 ColumnVector<T>::getFloat64(size_t n [[maybe_unused]]) const
{
    if constexpr (is_arithmetic_v<T>)
        return static_cast<Float64>(data[n]);
    else
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot get the value of {} as Float64", TypeName<T>);
}

template <typename T>
Float32 ColumnVector<T>::getFloat32(size_t n [[maybe_unused]]) const
{
    if constexpr (is_arithmetic_v<T>)
        return static_cast<Float32>(data[n]);
    else
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot get the value of {} as Float32", TypeName<T>);
}

template <typename T>
bool ColumnVector<T>::tryInsert(const DB::Field & x)
{
    NearestFieldType<T> value;
    if (!x.tryGet<NearestFieldType<T>>(value))
    {
        if constexpr (std::is_same_v<T, UInt8>)
        {
            /// It's also possible to insert boolean values into UInt8 column.
            bool boolean_value = false;
            if (x.tryGet<bool>(boolean_value))
            {
                data.push_back(static_cast<T>(boolean_value));
                return true;
            }
        }
        return false;
    }

    if constexpr (is_integer<T>)
    {
        /// NearestFieldType<T> is wider than T for narrow integers (e.g. Int64 for Int8),
        /// so a plain static_cast<T> silently wraps out-of-range values (1944 -> -104 for Int8).
        /// This corrupts data for narrow-integer Variant/Dynamic subcolumns: ColumnDynamic::insert
        /// treats a successful tryInsert as "the value fit an existing variant" and never widens
        /// it. Reject overflowing values so the caller can extend the Variant to a wider type.
        T result{};
        if (!accurate::convertNumeric<NearestFieldType<T>, T, /*strict=*/false>(value, result))
            return false;
        data.push_back(result);
        return true;
    }

    data.push_back(static_cast<T>(value));
    return true;
}

template <typename T>
#if !defined(DEBUG_OR_SANITIZER_BUILD)
void ColumnVector<T>::insertRangeFrom(const IColumn & src, size_t start, size_t length)
#else
void ColumnVector<T>::doInsertRangeFrom(const IColumn & src, size_t start, size_t length)
#endif
{
    const ColumnVector & src_vec = assert_cast<const ColumnVector &>(src);

    if (start > src_vec.data.size() || length > src_vec.data.size() - start)
        throwInsertRangeFromOutOfBound("ColumnVector<T>", start, length, src_vec.data.size());

    size_t old_size = data.size();
    data.resize(old_size + length);
    memcpy(data.data() + old_size, &src_vec.data[start], length * sizeof(data[0]));
}

/// Clears the lowest set bit. Clang turns this into `blsr` where the target has BMI.
static inline UInt64 blsr(UInt64 mask)
{
    return mask & (mask - 1);
}

/// If mask is a number of this kind: [0]*[1]* function returns the length of the cluster of 1s.
/// Otherwise it returns the special value: 0xFF.
static uint8_t prefixToCopy(UInt64 mask)
{
    if (mask == 0)
        return 0;
    if (mask == static_cast<UInt64>(-1))
        return 64;
    /// Row with index 0 correspond to the least significant bit.
    /// So the length of the prefix to copy is 64 - #(leading zeroes).
    const UInt64 leading_zeroes = __builtin_clzll(mask);
    if (mask == ((static_cast<UInt64>(-1) << leading_zeroes) >> leading_zeroes))
        return static_cast<uint8_t>(64 - leading_zeroes);
    return 0xFF;
}

static uint8_t suffixToCopy(UInt64 mask)
{
    const auto prefix_to_copy = prefixToCopy(~mask);
    return prefix_to_copy >= 64 ? prefix_to_copy : 64 - prefix_to_copy;
}

template <typename T>
class ResultInserter
{
private:
    PaddedPODArray<T> & container;

public:
    explicit ResultInserter(PaddedPODArray<T> & cont) : container(cont) {}

    void insertSingle(T element)
    {
        container.push_back(element);
    }

    void insertRange(const T * begin, const T * end)
    {
        container.insert(begin, end);
    }
};

template <typename T>
class InPlaceResultInserter
{
private:
    T * result_ptr;
    size_t & container_size;

public:
    explicit InPlaceResultInserter(T * ptr, size_t & size) : result_ptr(ptr), container_size(size) {}

    void insertSingle(T element)
    {
        *result_ptr = element;
        ++result_ptr;
        ++container_size;
    }

    void insertRange(const T * begin, const T * end)
    {
        size_t count = end - begin;
        memmove(result_ptr, begin, count * sizeof(T));
        result_ptr += count;
        container_size += count;
    }
};

DECLARE_DEFAULT_CODE(
template <typename T, typename Inserter, size_t SIMD_ELEMENTS>
inline void doFilterAligned(const UInt8 *& filt_pos, const UInt8 *& filt_end_aligned, const T *& data_pos, Inserter & inserter)
{
    while (filt_pos < filt_end_aligned)
    {
        UInt64 mask = bytes64MaskToBits64Mask(filt_pos);
        const uint8_t prefix_to_copy = prefixToCopy(mask);

        if (0xFF != prefix_to_copy)
        {
            inserter.insertRange(data_pos, data_pos + prefix_to_copy);
        }
        else
        {
            const uint8_t suffix_to_copy = suffixToCopy(mask);
            if (0xFF != suffix_to_copy)
            {
                inserter.insertRange(data_pos + SIMD_ELEMENTS - suffix_to_copy, data_pos + SIMD_ELEMENTS);
            }
            else
            {
                while (mask)
                {
                    size_t index = std::countr_zero(mask);
                    inserter.insertSingle(data_pos[index]);
                    mask = blsr(mask);
                }
            }
        }

        filt_pos += SIMD_ELEMENTS;
        data_pos += SIMD_ELEMENTS;
    }
}
)

#if defined(__SSSE3__) || (defined(__aarch64__) && defined(__ARM_NEON))
namespace
{
using UInt8x16 = UInt8 __attribute__((vector_size(16)));

#if defined(__SSSE3__)
/// Returns `source[control[i]]` in lane `i`; every index must be less than 16. AArch64 uses `tbl` directly, see `compressGroup`.
ALWAYS_INLINE UInt8x16 shuffleBytes(UInt8x16 source, UInt8x16 control)
{
    return std::bit_cast<UInt8x16>(_mm_shuffle_epi8(std::bit_cast<__m128i>(source), std::bit_cast<__m128i>(control)));
}
#endif

#if defined(__AVX2__)
using UInt32x8 = UInt32 __attribute__((vector_size(32)));
using UInt8x8 = UInt8 __attribute__((vector_size(8)));

/// Returns `source[control[i]]` in lane `i`. Clang lowers this loop to a single `vpermd`.
ALWAYS_INLINE UInt32x8 permuteDwords(UInt32x8 source, UInt32x8 control)
{
    UInt32x8 res{};
    for (size_t i = 0; i < 8; ++i)
        res[i] = source[control[i]];
    return res;
}

/// 4 and 8-byte elements are permuted as dwords in a 32-byte vector (`vpermd`), which moves twice as many rows per lookup.
/// It needs AVX2: without it the 32-byte permute is split or scalarized and is slower than two 16-byte shuffles.
template <size_t ELEMENT_WIDTH>
constexpr bool COMPRESS_DWORDS = ELEMENT_WIDTH >= 4;
#else
template <size_t ELEMENT_WIDTH>
constexpr bool COMPRESS_DWORDS = false;
#endif

/// `COMPRESS_32_BYTES`: one shuffle reads 32 bytes rather than 16. On ARM, 4 and 8-byte elements are permuted from 32 bytes
/// with the two-register `tbl`, two of which make the 32 output bytes.
/// `COPY_FEW_ROWS`: a block with at most one selected row per shuffle is copied one row at a time. On ARM only for 4 and 8-byte
/// elements: the shuffles of 1 and 2-byte elements are cheap enough that this branch, mispredicted on random filters, costs
/// more than it saves.
/// `COUNT_ROWS_NEAR_END_ONLY`: `doFilterAlignedShuffle` counts the rows of a block only near the end of the capacity, because
/// on AArch64 `std::popcount` is a round trip through the SIMD registers.
#if defined(__aarch64__) && defined(__ARM_NEON)
template <size_t ELEMENT_WIDTH>
constexpr bool COMPRESS_32_BYTES = ELEMENT_WIDTH >= 4;
template <size_t ELEMENT_WIDTH>
constexpr bool COPY_FEW_ROWS = ELEMENT_WIDTH >= 4;
constexpr bool COUNT_ROWS_NEAR_END_ONLY = true;
#else
template <size_t ELEMENT_WIDTH>
constexpr bool COMPRESS_32_BYTES = COMPRESS_DWORDS<ELEMENT_WIDTH>;
template <size_t ELEMENT_WIDTH>
constexpr bool COPY_FEW_ROWS = true;
constexpr bool COUNT_ROWS_NEAR_END_ONLY = false;
#endif

/// One shuffle handles 8 rows of 1-byte elements (a 256-entry table of 16 bytes would be too large for 16 rows),
/// otherwise the rows of a 16-byte vector (32-byte for `COMPRESS_32_BYTES`).
template <size_t ELEMENT_WIDTH>
constexpr size_t COMPRESS_ROWS = ELEMENT_WIDTH == 1 ? 8 : (COMPRESS_32_BYTES<ELEMENT_WIDTH> ? 32 : 16) / ELEMENT_WIDTH;

/// One shuffle stores a whole vector of `COMPRESS_ROWS` elements from the current count, which can be past all selected rows.
template <size_t ELEMENT_WIDTH>
constexpr size_t COMPRESS_MAX_OVERWRITE = COMPRESS_ROWS<ELEMENT_WIDTH> * ELEMENT_WIDTH;

/// Bytes per entry of `compress_table`: byte indices into 32 bytes take 32 (8 KiB for 4-byte elements), otherwise 16.
template <size_t ELEMENT_WIDTH>
constexpr size_t COMPRESS_CONTROL_BYTES = COMPRESS_32_BYTES<ELEMENT_WIDTH> && !COMPRESS_DWORDS<ELEMENT_WIDTH> ? 32 : 16;

/// For each mask of `COMPRESS_ROWS` rows, the control that moves the selected elements to the front: byte indices,
/// or dword indices for `COMPRESS_DWORDS`. Aligned to the entry size, so that no entry crosses a cache line.
template <size_t ELEMENT_WIDTH>
alignas(COMPRESS_CONTROL_BYTES<ELEMENT_WIDTH>) constexpr auto compress_table = []
{
    constexpr size_t rows = COMPRESS_ROWS<ELEMENT_WIDTH>;
    constexpr size_t units = COMPRESS_DWORDS<ELEMENT_WIDTH> ? ELEMENT_WIDTH / 4 : ELEMENT_WIDTH;
    std::array<std::array<UInt8, COMPRESS_CONTROL_BYTES<ELEMENT_WIDTH>>, 1 << rows> table{};
    for (size_t mask = 0; mask < table.size(); ++mask)
    {
        size_t out = 0;
        for (size_t row = 0; row < rows; ++row)
        {
            if ((mask >> row) & 1)
            {
                for (size_t unit = 0; unit < units; ++unit)
                    table[mask][out++] = static_cast<UInt8>(row * units + unit);
            }
        }
    }
    return table;
}();

/// The number of selected rows. On AArch64 with the same `cnt` as `groupOffsets`, so that the compiler shares it: `std::popcount`
/// would be lowered separately.
ALWAYS_INLINE size_t countRows(UInt64 mask)
{
#if defined(__aarch64__) && defined(__ARM_NEON)
    return vaddv_u8(vcnt_u8(vcreate_u8(mask)));
#else
    return std::popcount(mask);
#endif
}

#if defined(__aarch64__) && defined(__ARM_NEON)
/// Without FEAT_CSSC, `std::popcount` on AArch64 is a round trip through the SIMD registers (`fmov`, `cnt`, `addv`, `fmov`).
/// Rather than counting the rows of every group as it is stored, which would also chain each store to the previous count,
/// the write offsets of all groups of a block are computed at once, and the groups are independent.

/// Exclusive prefix sums of the selected rows for groups of `ROWS` rows: group `g` is byte `g / WORDS` of `words[g % WORDS]`.
template <size_t ROWS>
struct GroupOffsets
{
    static constexpr size_t WORDS = 8 / ROWS;
    UInt64 words[WORDS];
    size_t total;

    template <size_t GROUP>
    [[nodiscard]] ALWAYS_INLINE size_t get() const { return (words[GROUP % WORDS] >> (8 * (GROUP / WORDS))) & 0xFF; }
};

/// The multiplication below wraps around on purpose: the sums that carry past the top byte are not needed.
template <size_t ROWS>
ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW GroupOffsets<ROWS> groupOffsets(UInt64 mask)
{
    static_assert(ROWS == 4 || ROWS == 8);
    static constexpr UInt64 ONES = 0x0101010101010101ULL;

    /// The number of set bits in every byte, with one `cnt`.
    const auto count_bytes = [](UInt64 bits) { return vget_lane_u64(vreinterpret_u64_u8(vcnt_u8(vcreate_u8(bits))), 0); };
    const UInt64 count8 = count_bytes(mask);
    /// Byte `k` becomes the sum of bytes `0..k-1`: at most 56, so no byte carries into the next.
    const UInt64 base = count8 * (ONES << 8);

    GroupOffsets<ROWS> res{};
    res.total = (base >> 56) + (count8 >> 56);
    res.words[0] = base;
    if constexpr (ROWS == 4)
        res.words[1] = base + count_bytes(mask & (0x0F * ONES));
    return res;
}

/// Shuffles group `GROUP` of `COMPRESS_ROWS` rows with `tbl` and stores it at its offset. For 1-byte elements, `GROUP` is a
/// pair of 8-row groups that share one 16-byte load: a second load after a store that may alias it could not be merged.
template <size_t ELEMENT_WIDTH, size_t GROUP>
ALWAYS_INLINE void compressGroup(UInt64 mask, const GroupOffsets<COMPRESS_ROWS<ELEMENT_WIDTH>> & offsets, const uint8_t * src, uint8_t * dst)
{
    static constexpr size_t ROWS = COMPRESS_ROWS<ELEMENT_WIDTH>;
    static constexpr size_t BYTES = ROWS * ELEMENT_WIDTH;
    /// `UInt8` is `char8_t`, while the NEON intrinsics take `uint8_t`.
    const auto control = [mask](size_t group)
    { return reinterpret_cast<const uint8_t *>(compress_table<ELEMENT_WIDTH>[(mask >> (group * ROWS)) & ((1ULL << ROWS) - 1)].data()); };

    if constexpr (BYTES == 8)
    {
        /// The indices of the second group are moved to the upper half of the source.
        const uint8x16_t source = vld1q_u8(src + GROUP * 16);
        const uint8x8_t indices_lo = vld1_u8(control(GROUP * 2));
        const uint8x8_t indices_hi = vadd_u8(vld1_u8(control(GROUP * 2 + 1)), vdup_n_u8(8));
        const uint8x8_t shuffled_lo = vqtbl1_u8(source, indices_lo);
        const uint8x8_t shuffled_hi = vqtbl1_u8(source, indices_hi);
        vst1_u8(dst + offsets.template get<GROUP * 2>(), shuffled_lo);
        vst1_u8(dst + offsets.template get<GROUP * 2 + 1>(), shuffled_hi);
    }
    else if constexpr (BYTES == 16)
    {
        const uint8x16_t shuffled = vqtbl1q_u8(vld1q_u8(src + GROUP * 16), vld1q_u8(control(GROUP)));
        vst1q_u8(dst + offsets.template get<GROUP>() * ELEMENT_WIDTH, shuffled);
    }
    else
    {
        static_assert(BYTES == 32);
        const uint8x16x2_t source = vld1q_u8_x2(src + GROUP * 32);
        const uint8x16x2_t indices = vld1q_u8_x2(control(GROUP));
        uint8x16x2_t shuffled;
        shuffled.val[0] = vqtbl2q_u8(source, indices.val[0]);
        shuffled.val[1] = vqtbl2q_u8(source, indices.val[1]);
        vst1q_u8_x2(dst + offsets.template get<GROUP>() * ELEMENT_WIDTH, shuffled);
    }
}

/// All groups, unrolled at compile time (in a loop, `offsets` stayed in memory) and stored in order: a group overwrites what
/// the previous one wrote past its selected rows. Each group is loaded before it is stored and its store ends within its own
/// rows, so `dst` may alias `src`.
template <size_t ELEMENT_WIDTH, size_t... GROUPS>
ALWAYS_INLINE void compressGroups(
    UInt64 mask, const GroupOffsets<COMPRESS_ROWS<ELEMENT_WIDTH>> & offsets, const uint8_t * src, uint8_t * dst, std::index_sequence<GROUPS...>)
{
    (compressGroup<ELEMENT_WIDTH, GROUPS>(mask, offsets, src, dst), ...);
}
#endif

/// Writes the rows of the block at `data_pos` selected by `mask` to `res` and returns their number. Mixed blocks are compressed
/// with a table-driven byte shuffle. Up to `COMPRESS_MAX_OVERWRITE` bytes past the returned count may be written.
/// `res` may alias `data_pos` if it is not ahead of it (filtering in place): each store ends within the rows already loaded.
template <typename T, size_t SIMD_ELEMENTS>
ALWAYS_INLINE size_t compressBlock(UInt64 mask, const T * data_pos, T * res)
{
    static constexpr size_t ELEMENT_WIDTH = sizeof(T);
    static constexpr size_t ROWS = COMPRESS_ROWS<ELEMENT_WIDTH>;

    if (mask == static_cast<UInt64>(-1))
    {
        memmove(res, data_pos, SIMD_ELEMENTS * ELEMENT_WIDTH);
        return SIMD_ELEMENTS;
    }

    size_t count = 0;
    if (COPY_FEW_ROWS<ELEMENT_WIDTH> && countRows(mask) <= SIMD_ELEMENTS / ROWS)
    {
        /// Few selected rows: copying them one by one is cheaper than one shuffle per `ROWS` rows.
        while (mask)
        {
            res[count++] = data_pos[std::countr_zero(mask)];
            mask = blsr(mask);
        }
        return count;
    }

#if defined(__aarch64__) && defined(__ARM_NEON)
    static_assert(SIMD_ELEMENTS == 64, "Offsets are computed from a 64-bit mask");
    const GroupOffsets<ROWS> offsets = groupOffsets<ROWS>(mask);
    compressGroups<ELEMENT_WIDTH>(
        mask, offsets, reinterpret_cast<const uint8_t *>(data_pos), reinterpret_cast<uint8_t *>(res),
        std::make_index_sequence<SIMD_ELEMENTS / ROWS / (ELEMENT_WIDTH == 1 ? 2 : 1)>{});
    return offsets.total;
#else
    static constexpr size_t BYTES = ROWS * ELEMENT_WIDTH;
    static constexpr UInt64 ROWS_MASK = (1ULL << ROWS) - 1;

    for (size_t i = 0; i < SIMD_ELEMENTS; i += ROWS, mask >>= ROWS)
    {
        const UInt64 rows_mask = mask & ROWS_MASK;
#if defined(__AVX2__)
        if constexpr (COMPRESS_DWORDS<ELEMENT_WIDTH>)
        {
            UInt32x8 source;
            memcpy(&source, data_pos + i, sizeof(source));
            UInt8x8 control_bytes;
            memcpy(&control_bytes, compress_table<ELEMENT_WIDTH>[rows_mask].data(), sizeof(control_bytes));
            const UInt32x8 compressed = permuteDwords(source, __builtin_convertvector(control_bytes, UInt32x8));
            memcpy(res + count, &compressed, sizeof(compressed));
            count += std::popcount(rows_mask);
            continue;
        }
#endif
        UInt8x16 source{};
        memcpy(&source, data_pos + i, BYTES);
        UInt8x16 control;
        memcpy(&control, compress_table<ELEMENT_WIDTH>[rows_mask].data(), sizeof(control));
        UInt8x16 compressed = shuffleBytes(source, control);
        memcpy(res + count, &compressed, BYTES);
        count += std::popcount(rows_mask);
    }
    return count;
#endif
}

/// Filters whole blocks of `SIMD_ELEMENTS` rows into `res_data`.
template <typename T, typename Container, size_t SIMD_ELEMENTS>
void doFilterAlignedShuffle(const UInt8 *& filt_pos, const UInt8 *& filt_end_aligned, const T *& data_pos, Container & res_data)
{
    /// The writes of `compressBlock` past the selected rows land in the right padding, so an exact `result_size_hint` is kept.
    static_assert(Container::pad_right >= COMPRESS_MAX_OVERWRITE<sizeof(T)>);

    size_t current_offset = res_data.size();
    /// Use the capacity reserved from `result_size_hint` without reallocating.
    size_t reserve_size = res_data.capacity();
    res_data.resize(reserve_size);
    size_t alloc_size = SIMD_ELEMENTS * 2;
    /// A local copy: the compiler cannot keep `res_data.data()` in a register across byte stores that may alias it.
    T * res = res_data.data();

    while (filt_pos < filt_end_aligned)
    {
        const UInt64 mask = bytes64MaskToBits64Mask(filt_pos);
        /// Skipping empty blocks also keeps an empty array, which points to shared static memory, from being written.
        if (mask)
        {
            const size_t free_rows = reserve_size - current_offset;
            if ((!COUNT_ROWS_NEAR_END_ONLY || free_rows < SIMD_ELEMENTS) && free_rows < static_cast<size_t>(std::popcount(mask))) [[unlikely]]
            {
                reserve_size += alloc_size;
                res_data.resize(reserve_size);
                res = res_data.data();
                alloc_size *= 2;
            }
            current_offset += compressBlock<T, SIMD_ELEMENTS>(mask, data_pos, res + current_offset);
        }

        filt_pos += SIMD_ELEMENTS;
        data_pos += SIMD_ELEMENTS;
    }
    res_data.resize_exact(current_offset);
}
}
#endif

template <typename T>
void ColumnVector<T>::insertFromEither(
    const IColumn & src_true, bool src_true_is_const, const IColumn & src_false, bool src_false_is_const, const IColumn::Filter & condition)
{
    insertFromEitherFixedSize(
        data,
        assert_cast<const Self &>(src_true).getData(),
        src_true_is_const,
        assert_cast<const Self &>(src_false).getData(),
        src_false_is_const,
        condition);
}

template <typename T>
ColumnPtr ColumnVector<T>::filter(const IColumn::Filter & filt, ssize_t result_size_hint) const
{
    size_t size = data.size();
    if (size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), size);

    auto res = this->create();
    Container & res_data = res->getData();

    if (result_size_hint)
        res_data.reserve_exact(result_size_hint > 0 ? result_size_hint : size);

    const UInt8 * filt_pos = filt.data();
    const UInt8 * filt_end = filt_pos + size;
    const T * data_pos = data.data();

    /** A slightly more optimized version.
      * Based on the assumption that often pieces of consecutive values
      *  completely pass or do not pass the filter.
      * Therefore, we will optimistically check the parts of `SIMD_ELEMENTS` values.
      */
    static constexpr size_t SIMD_ELEMENTS = 64;
    const UInt8 * filt_end_aligned = filt_pos + size / SIMD_ELEMENTS * SIMD_ELEMENTS;

#if defined(__SSSE3__) || (defined(__aarch64__) && defined(__ARM_NEON))
    if constexpr (sizeof(T) == 1 || sizeof(T) == 2 || sizeof(T) == 4 || sizeof(T) == 8)
        doFilterAlignedShuffle<T, Container, SIMD_ELEMENTS>(filt_pos, filt_end_aligned, data_pos, res_data);
    else
#endif
    {
        ResultInserter<T> inserter(res_data);
        TargetSpecific::Default::doFilterAligned<T, ResultInserter<T>, SIMD_ELEMENTS>(filt_pos, filt_end_aligned, data_pos, inserter);
    }

    while (filt_pos < filt_end)
    {
        if (*filt_pos)
            res_data.push_back(*data_pos);

        ++filt_pos;
        ++data_pos;
    }

    return res;
}

template <typename T>
void ColumnVector<T>::filter(const IColumn::Filter & filt)
{
    const auto size = data.size();
    const auto filter_size = filt.size();

    if (size != filter_size)
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filter_size, size);

    const UInt8 * filt_pos = filt.data();
    const UInt8 * filt_end = filt_pos + size;
    const T * data_pos = data.data();
    T * result_data = data.data();
    size_t result_size = 0;

    /** A slightly more optimized version.
      * Based on the assumption that often pieces of consecutive values
      *  completely pass or do not pass the filter.
      * Therefore, we will optimistically check the parts of `SIMD_ELEMENTS` values.
      */
    static constexpr size_t SIMD_ELEMENTS = 64;
    const UInt8 * filt_end_aligned = filt_pos + size / SIMD_ELEMENTS * SIMD_ELEMENTS;

#if defined(__SSSE3__) || (defined(__aarch64__) && defined(__ARM_NEON))
    if constexpr (sizeof(T) == 1 || sizeof(T) == 2 || sizeof(T) == 4 || sizeof(T) == 8)
    {
        for (; filt_pos < filt_end_aligned; filt_pos += SIMD_ELEMENTS, data_pos += SIMD_ELEMENTS)
            result_size += compressBlock<T, SIMD_ELEMENTS>(bytes64MaskToBits64Mask(filt_pos), data_pos, result_data + result_size);
    }
    else
#endif
    {
        InPlaceResultInserter<T> inserter(result_data, result_size);
        TargetSpecific::Default::doFilterAligned<T, InPlaceResultInserter<T>, SIMD_ELEMENTS>(filt_pos, filt_end_aligned, data_pos, inserter);
    }

    while (filt_pos < filt_end)
    {
        if (*filt_pos)
            result_data[result_size++] = *data_pos;

        ++filt_pos;
        ++data_pos;
    }

    data.resize_assume_reserved(result_size);
}

template <typename T>
void ColumnVector<T>::expand(const IColumn::Filter & mask, bool inverted)
{
    expandDataByMask<T>(data, mask, inverted);
}

template <typename T>
void ColumnVector<T>::applyZeroMap(const IColumn::Filter & filt, bool inverted)
{
    size_t size = data.size();
    if (size != filt.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of filter ({}) doesn't match size of column ({})", filt.size(), size);

    const UInt8 * filt_pos = filt.data();
    const UInt8 * filt_end = filt_pos + size;
    T * data_pos = data.data();

    if (inverted)
    {
        for (; filt_pos < filt_end; ++filt_pos, ++data_pos)
            if (!*filt_pos)
                *data_pos = 0;
    }
    else
    {
        for (; filt_pos < filt_end; ++filt_pos, ++data_pos)
            if (*filt_pos)
                *data_pos = 0;
    }
}

template <typename T>
ColumnPtr ColumnVector<T>::permute(const IColumn::Permutation & perm, size_t limit) const
{
    return permuteImpl(*this, perm, limit);
}

template <typename T>
ColumnPtr ColumnVector<T>::index(const IColumn & indexes, size_t limit) const
{
    return selectIndexImpl(*this, indexes, limit);
}

namespace
{

MULTITARGET_FUNCTION_X86_V4(
MULTITARGET_FUNCTION_HEADER(template <typename ValueType, bool use_window, int padding_elements = std::min(size_t(4), ColumnVector<ValueType>::Container::pad_right / sizeof(ValueType))> void),
replicateImpl,
MULTITARGET_FUNCTION_BODY((const ValueType * __restrict data, size_t size, [[maybe_unused]] size_t window_size, const IColumn::Offsets & offsets, ValueType * __restrict result) /// NOLINT
{
    auto *it = result;

    if constexpr (use_window && padding_elements >= 2)
    {
        for (size_t i = 0; i < size; ++i)
        {
            size_t span_size = (offsets[i] - offsets[static_cast<ssize_t>(i) - 1]);
            if (!span_size)
                continue;
            /// We will do block writes of "padding_elements" size from left to write, so writing more bytes than necessary is ok
            /// as the data will be overwritten by the next offset (or it's part of the padding)
            size_t iterations = (span_size + padding_elements - 1) / padding_elements;
            for (size_t copy_iteration = 0; copy_iteration < iterations; copy_iteration++)
            {
                std::fill(it + copy_iteration * padding_elements, it + (copy_iteration + 1) * padding_elements, data[i]);
            }
            it = result + offsets[i];

            if constexpr (use_window)
                if (i + window_size - 1 < size && offsets[i] == offsets[static_cast<ssize_t>(i + window_size) - 1])
                    i += window_size - 1;
        }
    }
    else
    {
        for (size_t i = 0; i < size; ++i)
        {
            auto * span_end = result + offsets[i];
            std::fill(it, span_end, data[i]);
            it = span_end;
            if constexpr (use_window)
                if (i + window_size - 1 < size && offsets[i] == offsets[static_cast<ssize_t>(i + window_size) - 1])
                    i += window_size - 1;
        }
    }
})
)

}

template <typename T>
ColumnPtr ColumnVector<T>::replicate(const IColumn::Offsets & offsets) const
{
    const size_t size = data.size();
    if (size != offsets.size())
        throw Exception(ErrorCodes::SIZES_OF_COLUMNS_DOESNT_MATCH, "Size of offsets {} doesn't match size of column {}", offsets.size(), size);

    if (size == 0 || offsets.back() == 0)
        return this->create();

    auto res = this->create(offsets.back());

    /// This formula provides the optimum for a very simplified and probably wrong model for the number of additional checks (offsets[i] == offsets[static_cast<ssize_t>(i + window) - 1])
    /// The threshold of 16 is chosen experimentally, based on the case when all offsets are 0 and we spend no time doing actual copying (i.e. the overhead
    /// from these additional checks is pronounced the most).
    const size_t window_size = static_cast<size_t>(sqrt(1 + size / offsets.back()));
    bool use_window = window_size > 16;

#if USE_X86_64_MULTITARGET_CODE
    if (isArchSupported(TargetArch::x86_64_v4))
        if (use_window)
            replicateImpl_x86_64_v4<T, true>(data.data(), size, window_size, offsets, res->getData().data());
        else
            replicateImpl_x86_64_v4<T, false>(data.data(), size, window_size, offsets, res->getData().data());
    else
#endif
    {
        if (use_window)
            replicateImpl<T, true>(data.data(), size, window_size, offsets, res->getData().data());
        else
            replicateImpl<T, false>(data.data(), size, window_size, offsets, res->getData().data());
    }

    return res;
}

template <typename T>
void ColumnVector<T>::getExtremes(Field & min, Field & max, size_t start, size_t end) const
{
    if (start >= end)
    {
        min = T(0);
        max = T(0);
        return;
    }

    /** Skip all NaNs in extremes calculation.
        * If all values are NaNs, then return NaN.
        * NOTE: There exist many different NaNs.
        * Different NaN could be returned: not bit-exact value as one of NaNs from column.
        */
    if constexpr (has_find_extreme_implementation<T> && is_floating_point<T>)
    {
        auto cur_min = findExtremeMin(data.data(), start, end);
        auto cur_max = findExtremeMax(data.data(), start, end);

        if (!cur_min || !cur_max)
        {
            min = NaNOrZero<T>();
            max = NaNOrZero<T>();
            return;
        }

        min = NearestFieldType<T>(*cur_min);
        max = NearestFieldType<T>(*cur_max);
        return;
    }

    size_t i = start;
    if constexpr (is_floating_point<T>)
    {
        for (; i < end; i++)
        {
            if (!isNaN(data[i]))
                break;
        }
        if (i == end)
        {
            min = NaNOrZero<T>();
            max = NaNOrZero<T>();
            return;
        }
    }

    T cur_min = data.data()[i];
    T cur_max = data.data()[i];

    i++;
    for (; i < end; i++)
    {
        if constexpr (is_floating_point<T>)
        {
            if (isNaN(data[i]))
                continue;
        }

        const T & x = data.data()[i];
        cur_min = std::min(x, cur_min);
        cur_max = std::max(x, cur_max);
    }

    min = NearestFieldType<T>(cur_min);
    max = NearestFieldType<T>(cur_max);
}

template <typename T>
ColumnPtr ColumnVector<T>::compress(bool force_compression) const
{
    const size_t data_size = data.size();
    const size_t source_size = data_size * sizeof(T);

    /// Don't compress small blocks.
    if (source_size < 4096) /// A wild guess.
        return ColumnCompressed::wrap(this->getPtr());

    auto compressed = ColumnCompressed::compressBuffer(data.data(), source_size, force_compression);

    if (!compressed)
        return ColumnCompressed::wrap(this->getPtr());

    const size_t compressed_size = compressed->size();
    return ColumnCompressed::create(data_size, compressed_size,
        [my_compressed = std::move(compressed), column_size = data_size]
        {
            auto res = ColumnVector<T>::create(column_size);
            ColumnCompressed::decompressBuffer(
                my_compressed->data(), res->getData().data(), my_compressed->size(), column_size * sizeof(T));
            return res;
        });
}

template <typename T>
ColumnPtr ColumnVector<T>::createWithOffsets(const IColumn::Offsets & offsets, const ColumnConst & column_with_default_value, size_t total_rows, size_t shift) const
{
    if (offsets.size() + shift != size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Incompatible sizes of offsets ({}), shift ({}) and size of column {}", offsets.size(), shift, size());

    auto res = this->create();
    auto & res_data = res->getData();

    T default_value = assert_cast<const ColumnVector<T> &>(column_with_default_value.getDataColumn()).getElement(0);
    res_data.resize_fill(total_rows, default_value);
    for (size_t i = 0; i < offsets.size(); ++i)
        res_data[offsets[i]] = data[i + shift];

    return res;
}

template <typename T>
void ColumnVector<T>::updateAt(const IColumn & src, size_t dst_pos, size_t src_pos)
{
    const auto & src_data = assert_cast<const Self &>(src).getData();
    data[dst_pos] = src_data[src_pos];
}

DECLARE_DEFAULT_CODE(
    template <typename Container, typename Type> void vectorIndexImpl(
    const Container & data, const PaddedPODArray<Type> & indexes, size_t limit, Container & res_data)
    {
        for (size_t i = 0; i < limit; ++i)
            res_data[i] = data[indexes[i]];
    }
);

DECLARE_X86_ICELAKE_SPECIFIC_CODE(
    template <typename Container, typename Type>
    __attribute__((no_sanitize("memory"))) /// False positive on _mm512_permutex2var_epi8
    void vectorIndexImpl(const Container & data, const PaddedPODArray<Type> & indexes, size_t limit, Container & res_data)
    {
        static constexpr UInt64 MASK64 = 0xffffffffffffffff;
        const size_t limit64 = limit & ~63;
        size_t pos = 0;
        size_t data_size = data.size();

        auto data_pos = reinterpret_cast<const UInt8 *>(data.data());
        auto indexes_pos = reinterpret_cast<const UInt8 *>(indexes.data());
        auto res_pos = reinterpret_cast<UInt8 *>(res_data.data());

        if (limit == 0)
            return; /// nothing to do, just return

        if (data_size <= 64)
        {
            /// one single mask load for table size <= 64
            __mmask64 last_mask = MASK64 >> (64 - data_size);
            __m512i table1 = _mm512_maskz_loadu_epi8(last_mask, data_pos);

            /// 64 bytes table lookup using one single permutexvar_epi8
            while (pos < limit64)
            {
                __m512i vidx = _mm512_loadu_epi8(indexes_pos + pos);
                __m512i out = _mm512_permutexvar_epi8(vidx, table1);
                _mm512_storeu_epi8(res_pos + pos, out);
                pos += 64;
            }
            /// tail handling
            if (limit > limit64)
            {
                __mmask64 tail_mask = MASK64 >> (limit64 + 64 - limit);
                __m512i vidx = _mm512_maskz_loadu_epi8(tail_mask, indexes_pos + pos);
                __m512i out = _mm512_permutexvar_epi8(vidx, table1);
                _mm512_mask_storeu_epi8(res_pos + pos, tail_mask, out);
            }
        }
        else if (data_size <= 128)
        {
            /// table size (64, 128] requires 2 zmm load
            __mmask64 last_mask = MASK64 >> (128 - data_size);
            __m512i table1 = _mm512_loadu_epi8(data_pos);
            __m512i table2 = _mm512_maskz_loadu_epi8(last_mask, data_pos + 64);

            /// 128 bytes table lookup using one single permute2xvar_epi8
            while (pos < limit64)
            {
                __m512i vidx = _mm512_loadu_epi8(indexes_pos + pos);
                __m512i out = _mm512_permutex2var_epi8(table1, vidx, table2);
                _mm512_storeu_epi8(res_pos + pos, out);
                pos += 64;
            }
            if (limit > limit64)
            {
                __mmask64 tail_mask = MASK64 >> (limit64 + 64 - limit);
                __m512i vidx = _mm512_maskz_loadu_epi8(tail_mask, indexes_pos + pos);
                __m512i out = _mm512_permutex2var_epi8(table1, vidx, table2);
                _mm512_mask_storeu_epi8(res_pos + pos, tail_mask, out);
            }
        }
        else
        {
            if (data_size > 256)
            {
                /// byte index will not exceed 256 boundary.
                data_size = 256;
            }

            __m512i table1 = _mm512_loadu_epi8(data_pos);
            __m512i table2 = _mm512_loadu_epi8(data_pos + 64);
            __m512i table3;
            __m512i table4;
            if (data_size <= 192)
            {
                /// only 3 tables need to load if size <= 192
                __mmask64 last_mask = MASK64 >> (192 - data_size);
                table3 = _mm512_maskz_loadu_epi8(last_mask, data_pos + 128);
                table4 = _mm512_setzero_si512();
            }
            else
            {
                __mmask64 last_mask = MASK64 >> (256 - data_size);
                table3 = _mm512_loadu_epi8(data_pos + 128);
                table4 = _mm512_maskz_loadu_epi8(last_mask, data_pos + 192);
            }

            /// 256 bytes table lookup can use: 2 permute2xvar_epi8 plus 1 blender with MSB
            while (pos < limit64)
            {
                __m512i vidx = _mm512_loadu_epi8(indexes_pos + pos);
                __m512i tmp1 = _mm512_permutex2var_epi8(table1, vidx, table2);
                __m512i tmp2 = _mm512_permutex2var_epi8(table3, vidx, table4);
                __mmask64 msb = _mm512_movepi8_mask(vidx);
                __m512i out = _mm512_mask_blend_epi8(msb, tmp1, tmp2);
                _mm512_storeu_epi8(res_pos + pos, out);
                pos += 64;
            }
            if (limit > limit64)
            {
                __mmask64 tail_mask = MASK64 >> (limit64 + 64 - limit);
                __m512i vidx = _mm512_maskz_loadu_epi8(tail_mask, indexes_pos + pos);
                __m512i tmp1 = _mm512_permutex2var_epi8(table1, vidx, table2);
                __m512i tmp2 = _mm512_permutex2var_epi8(table3, vidx, table4);
                __mmask64 msb = _mm512_movepi8_mask(vidx);
                __m512i out = _mm512_mask_blend_epi8(msb, tmp1, tmp2);
                _mm512_mask_storeu_epi8(res_pos + pos, tail_mask, out);
            }
        }
    }
);

template <typename T>
template <typename Type>
ColumnPtr ColumnVector<T>::indexImpl(const PaddedPODArray<Type> & indexes, size_t limit) const
{
    chassert(limit <= indexes.size());

    auto res = this->create(limit);
    typename Self::Container & res_data = res->getData();
#if USE_X86_64_MULTITARGET_CODE
    if constexpr (sizeof(T) == 1 && sizeof(Type) == 1)
    {
        /// VBMI optimization only applicable for (U)Int8 types
        if (isArchSupported(TargetArch::x86_64_icelake))
        {
            TargetSpecific::x86_64_icelake::vectorIndexImpl<Container, Type>(data, indexes, limit, res_data);
            return res;
        }
    }
#endif
    TargetSpecific::Default::vectorIndexImpl<Container, Type>(data, indexes, limit, res_data);

    return res;
}

template <typename T>
std::span<char> ColumnVector<T>::insertRawUninitialized(size_t count)
{
    size_t start = data.size();
    data.resize(start + count);
    return {reinterpret_cast<char *>(data.data() + start), count * sizeof(T)};
}

template <typename T>
bool ColumnVector<T>::hasOnlyTypeDefaults() const
{
    /// A conservative bit check intentionally keeps -0.0 columns physical.
    return memoryIsZero(data.data(), 0, data.size() * sizeof(T));
}

template <typename T>
void ColumnVector<T>::serializeAsComparable(size_t n, String & out) const
{
    if constexpr (std::is_integral_v<T>)
    {
        auto value = data[n];
        transformEndianness<std::endian::big>(value);
        if constexpr (std::is_signed_v<T>)
        {
            char * bytes = reinterpret_cast<char *>(&value);
            bytes[0] ^= 0x80;
        }
        out.append(reinterpret_cast<const char *>(&value), sizeof(T));
    }
    else if constexpr (is_big_int_v<T>)
    {
        auto value = data[n];
        transformEndianness<std::endian::big>(value);
        if constexpr (is_signed_v<T>)
        {
            char * bytes = reinterpret_cast<char *>(&value);
            bytes[0] ^= 0x80;
        }
        out.append(reinterpret_cast<const char *>(&value), sizeof(T));
    }
    else if constexpr (std::is_same_v<T, Float32>)
    {
        UInt32 bits = std::bit_cast<UInt32>(data[n]);
        if (std::isnan(data[n]))
            bits = 0xFFFFFFFFU;
        else
        {
            if (bits == 0x80000000U)
                bits = 0;
            if (bits & 0x80000000U)
                bits = ~bits;
            else
                bits ^= 0x80000000U;
        }
        transformEndianness<std::endian::big>(bits);
        out.append(reinterpret_cast<const char *>(&bits), sizeof(UInt32));
    }
    else if constexpr (std::is_same_v<T, Float64>)
    {
        UInt64 bits = std::bit_cast<UInt64>(data[n]);
        if (std::isnan(data[n]))
            bits = 0xFFFFFFFFFFFFFFFFULL;
        else
        {
            if (bits == 0x8000000000000000ULL)
                bits = 0;
            if (bits & 0x8000000000000000ULL)
                bits = ~bits;
            else
                bits ^= 0x8000000000000000ULL;
        }
        transformEndianness<std::endian::big>(bits);
        out.append(reinterpret_cast<const char *>(&bits), sizeof(UInt64));
    }
    else if constexpr (std::is_same_v<T, UUID>)
    {
        auto value = data[n].toUnderType();
        transformEndianness<std::endian::big>(value);
        out.append(reinterpret_cast<const char *>(&value), sizeof(UInt128));
    }
    else
    {
        IColumn::serializeAsComparable(n, out);
    }
}

template <typename T>
void ColumnVector<T>::batchSerializeAsComparable(
    size_t num_rows,
    VectorWithMemoryTracking<String> & out,
    const IColumn::Permutation * permutation,
    const UInt8 * null_map) const
{
    batchSerializeAsComparableImpl(
        num_rows, out, permutation, null_map,
        [this](size_t src, String & dst) { serializeAsComparable(src, dst); });
}

/// Explicit template instantiations - to avoid code bloat in headers.
template class ColumnVector<UInt8>;
template class ColumnVector<UInt16>;
template class ColumnVector<UInt32>;
template class ColumnVector<UInt64>;
template class ColumnVector<UInt128>;
template class ColumnVector<UInt256>;
template class ColumnVector<Int8>;
template class ColumnVector<Int16>;
template class ColumnVector<Int32>;
template class ColumnVector<Int64>;
template class ColumnVector<Int128>;
template class ColumnVector<Int256>;
template class ColumnVector<BFloat16>;
template class ColumnVector<Float32>;
template class ColumnVector<Float64>;
template class ColumnVector<UUID>;
template class ColumnVector<IPv4>;
template class ColumnVector<IPv6>;

INSTANTIATE_INDEX_TEMPLATE_IMPL(ColumnVector)
/// Used by ColumnVariant.cpp
template ColumnPtr ColumnVector<UInt8>::indexImpl<UInt16>(const PaddedPODArray<UInt16> & indexes, size_t limit) const;
template ColumnPtr ColumnVector<UInt8>::indexImpl<UInt32>(const PaddedPODArray<UInt32> & indexes, size_t limit) const;
template ColumnPtr ColumnVector<UInt8>::indexImpl<UInt64>(const PaddedPODArray<UInt64> & indexes, size_t limit) const;
template ColumnPtr ColumnVector<UInt64>::indexImpl<UInt8>(const PaddedPODArray<UInt8> & indexes, size_t limit) const;
template ColumnPtr ColumnVector<UInt64>::indexImpl<UInt16>(const PaddedPODArray<UInt16> & indexes, size_t limit) const;
template ColumnPtr ColumnVector<UInt64>::indexImpl<UInt32>(const PaddedPODArray<UInt32> & indexes, size_t limit) const;

/// `size_t` is not covered by the instantiations above where it is a type of its own.
#if defined(SIZE_T_IS_A_DISTINCT_TYPE)
template ColumnPtr ColumnVector<UInt8>::indexImpl<size_t>(const PaddedPODArray<size_t> & indexes, size_t limit) const;
template ColumnPtr ColumnVector<UInt64>::indexImpl<size_t>(const PaddedPODArray<size_t> & indexes, size_t limit) const;
#endif
}
