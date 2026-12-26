#pragma once

#include <IO/ArraysLittleEndian.h>
#include <IO/ReadBuffer.h>
#include <IO/VarInt.h>
#include <IO/WriteBuffer.h>
#include <Common/NaNUtils.h>
#include <Common/PODArray.h>
#include <base/extended_types.h>
#include <base/sort.h>
#include <base/types.h>

#include <ipnsort.h>

namespace DB
{
struct Settings;

/// The maximum number of values in a serialized state.
inline constexpr size_t QUANTILE_EXACT_MAX_ARRAY_SIZE = 1'000'000'000;

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
    extern const int TOO_LARGE_ARRAY_SIZE;
}

/// Interpolation delta `b - a` as Float64. Integral Value subtracts in Int128 (the widest
/// integral Value is (U)Int64, so the difference is exact and cannot overflow) before casting;
/// floating Value subtracts in Float64.
template <typename Value>
static inline Float64 quantileExactInterpolationDelta(const Value & a, const Value & b)
{
    if constexpr (is_integer<Value>)
        return static_cast<Float64>(static_cast<Int128>(b) - static_cast<Int128>(a));
    else
        return static_cast<Float64>(b) - static_cast<Float64>(a);
}

/// `a + weight * (b - a)`, but `a` itself at an exact rank, where `0 * (b - a)` is NaN for an infinite delta.
template <typename Value>
static inline Float64 quantileExactInterpolate(const Value & a, const Value & b, Float64 weight)
{
    if (weight == 0)
        return static_cast<Float64>(a);
    return static_cast<Float64>(a) + weight * quantileExactInterpolationDelta(a, b);
}


/// Whether a previous selection on the same state left the range partitioned around `nth` or `nth - 1`, judged by up
/// to 4 samples on each side. The last element, where a running window frame appends, is not sampled.
template <typename T, typename Less>
bool quantileExactLooksPartitioned(const T * first, const T * nth, const T * last, Less & less)
{
    static constexpr size_t max_samples = 4;
    const size_t index = static_cast<size_t>(nth - first);
    const size_t left_size = std::max<size_t>(index, 1);
    const size_t right_size = static_cast<size_t>(last - nth) - 2;
    const size_t left_samples = std::min(max_samples, left_size);
    const size_t right_samples = std::min(max_samples, right_size);
    const size_t left_step = left_size / left_samples;
    const size_t right_step = right_size / right_samples;

    T max_left = first[left_step / 2];
    for (size_t i = 1; i < left_samples; ++i)
        max_left = std::max(max_left, first[left_step / 2 + i * left_step], less);

    const T * right = nth + 1;
    T min_right = right[right_step / 2];
    for (size_t i = 1; i < right_samples; ++i)
        min_right = std::min(min_right, right[right_step / 2 + i * right_step], less);

    if (!less(*nth, max_left) && !less(min_right, *nth))
        return true;
    return index >= 1 && !less(nth[-1], max_left) && !less(min_right, nth[-1]);
}

/// Moves the `last - nth` greatest values (at most 8) to [nth, last), the least of them to `nth`. One pass over
/// [first, nth) only records the candidates, and at most 8 values move at the end.
template <typename T, typename Less>
void quantileExactSelectGreatest(T * first, T * nth, T * last, Less & less)
{
    static constexpr size_t max_count = 8;
    const size_t count = static_cast<size_t>(last - nth);
    T * candidates[max_count];
    for (size_t i = 0; i < count; ++i)
        candidates[i] = nth + i;

    auto find_least = [&]
    {
        size_t least = 0;
        for (size_t i = 1; i < count; ++i)
            if (less(*candidates[i], *candidates[least]))
                least = i;
        return least;
    };

    size_t least = find_least();
    T threshold = *candidates[least];
    bool replaced = false;
    auto visit = [&](T * it)
    {
        if (unlikely(less(threshold, *it)))
        {
            candidates[least] = it;
            least = find_least();
            threshold = *candidates[least];
            replaced = true;
        }
    };

    /// 4 values per iteration: with one, the speed of this loop on x86 depended on its code alignment.
    static constexpr size_t unroll = 4;
    if (first != nth)
    {
        if (less(*first, nth[-1]))
        {
            T * it = nth;
            for (; static_cast<size_t>(it - first) >= unroll; it -= unroll)
                for (size_t i = 1; i <= unroll; ++i)
                    visit(it - i);
            while (it != first)
                visit(--it);
        }
        else
        {
            T * it = first;
            for (; static_cast<size_t>(nth - it) >= unroll; it += unroll)
                for (size_t i = 0; i < unroll; ++i)
                    visit(it + i);
            for (; it != nth; ++it)
                visit(it);
        }
    }

    if (replaced)
    {
        UInt32 occupied = 0;
        for (size_t i = 0; i < count; ++i)
            if (candidates[i] >= nth)
                occupied |= 1u << (candidates[i] - nth);

        size_t free_slot = 0;
        for (size_t i = 0; i < count; ++i)
        {
            if (candidates[i] >= nth)
                continue;
            while (occupied & (1u << free_slot))
                ++free_slot;
            std::swap(*candidates[i], nth[free_slot]);
            candidates[i] = nth + free_slot;
            occupied |= 1u << free_slot;
        }
    }
    std::swap(*nth, *candidates[least]);
}

/// The same for the `nth - first + 1` least values (at most 8): the greatest of them goes to `nth`.
template <typename T, typename Less>
void quantileExactSelectLeast(T * first, T * nth, T * last, Less & less)
{
    static constexpr size_t max_count = 8;
    const size_t count = static_cast<size_t>(nth - first) + 1;
    T * candidates[max_count];
    for (size_t i = 0; i < count; ++i)
        candidates[i] = first + i;

    auto find_greatest = [&]
    {
        size_t greatest = 0;
        for (size_t i = 1; i < count; ++i)
            if (less(*candidates[greatest], *candidates[i]))
                greatest = i;
        return greatest;
    };

    size_t greatest = find_greatest();
    T threshold = *candidates[greatest];
    bool replaced = false;
    auto visit = [&](T * it)
    {
        if (unlikely(less(*it, threshold)))
        {
            candidates[greatest] = it;
            greatest = find_greatest();
            threshold = *candidates[greatest];
            replaced = true;
        }
    };

    static constexpr size_t unroll = 4;
    if (nth + 1 != last)
    {
        if (less(nth[1], last[-1]))
        {
            T * it = nth + 1;
            for (; static_cast<size_t>(last - it) >= unroll; it += unroll)
                for (size_t i = 0; i < unroll; ++i)
                    visit(it + i);
            for (; it != last; ++it)
                visit(it);
        }
        else
        {
            T * it = last;
            for (; static_cast<size_t>(it - (nth + 1)) >= unroll; it -= unroll)
                for (size_t i = 1; i <= unroll; ++i)
                    visit(it - i);
            while (it != nth + 1)
                visit(--it);
        }
    }

    if (replaced)
    {
        UInt32 occupied = 0;
        for (size_t i = 0; i < count; ++i)
            if (candidates[i] <= nth)
                occupied |= 1u << (candidates[i] - first);

        size_t free_slot = 0;
        for (size_t i = 0; i < count; ++i)
        {
            if (candidates[i] <= nth)
                continue;
            while (occupied & (1u << free_slot))
                ++free_slot;
            std::swap(*candidates[i], first[free_slot]);
            candidates[i] = first + free_slot;
            occupied |= 1u << free_slot;
        }
    }
    std::swap(*nth, *candidates[greatest]);
}

/// Same result as `::nth_element`. Unordered ranges of up to 4096 values use `ipnsort::try_select`, whose partition
/// does not branch on the values; outer targets and ranges that look nearly ordered or partitioned keep Floyd-Rivest.
/// A target among the 8 greatest or least values of a range of up to 600 takes one pass over the range.
template <typename T>
void quantileExactNthElementImpl(T * first, T * nth, T * last)
{
    std::less<T> less_impl;
    ComparatorWrapper<std::less<T>> less = less_impl;
    auto greater = [&](const T & a, const T & b) { return less(b, a); };

    size_t len = static_cast<size_t>(last - first);
    size_t index = static_cast<size_t>(nth - first);

    static constexpr size_t max_introselect_size = 4096;
    static constexpr size_t floyd_rivest_sample_threshold = 600;
    if (len > max_introselect_size
        || (len > floyd_rivest_sample_threshold && (index < len / 32 || index >= len - len / 32)))
    {
        ::nth_element(first, nth, last);
        return;
    }

    static constexpr size_t max_extreme_rank = 8;
    if (len - index <= max_extreme_rank)
    {
        quantileExactSelectGreatest(first, nth, last, less);
        return;
    }

    if (index < max_extreme_rank)
    {
        quantileExactSelectLeast(first, nth, last, less);
        return;
    }

    const bool partition_checked = len >= 17 && index <= len / 2;
    if (partition_checked && quantileExactLooksPartitioned(first, nth, last, less))
    {
        ::nth_element(first, nth, last);
        return;
    }

    if (len >= 256 || (len >= 64 && (index > len / 2 || index < len / 8)))
    {
        const size_t samples = len > 600 ? 128 : 32;
        const size_t max_descents = len > 600 ? 32 : 3;
        const size_t step = len / samples;
        size_t descents = 0;
        for (size_t i = 1; i < samples; ++i)
            descents += less(first[i * step], first[(i - 1) * step]);

        if (descents == 0 && std::is_sorted(first, last, less))
            return;

        if (descents == samples - 1 && std::is_sorted(first, last, greater))
        {
            std::reverse(first, last);
            return;
        }

        if (descents <= max_descents)
        {
            ::nth_element(first, nth, last);
            return;
        }
    }
    else
    {
        /// A sorted range passes the partition check.
        if (!partition_checked && std::is_sorted(first, last, less))
            return;

        if (std::is_sorted(first, last, greater))
        {
            std::reverse(first, last);
            return;
        }
    }

    if (!ipnsort::try_select(first, nth, last, less))
        ::nth_element(first, nth, last);
}

template <typename T>
void quantileExactNthElement(T * first, T * nth, T * last)
{
    if (nth >= last)
        return;

#ifndef NDEBUG
    ::shuffle(first, last);
#endif

    quantileExactNthElementImpl(first, nth, last);

#ifndef NDEBUG
    ::shuffle(first, nth);
    ::shuffle(nth + 1, last);
#endif
}


template <typename Value, typename Derived>
struct QuantileExactBase
{
    /// The memory will be allocated to several elements at once, so that the state occupies 64 bytes.
    static constexpr size_t bytes_in_arena = 64 - sizeof(PODArray<Value>);
    using Array = PODArrayWithStackMemory<Value, bytes_in_arena>;
    Array array;

    void add(const Value & x)
    {
        /// We must skip NaNs as they are not compatible with comparison sorting.
        if (!isNaN(x))
            array.push_back(x);
    }

    /// Adds `count` values, skipping NaNs.
    void addMany(const Value * __restrict values, size_t count)
    {
        if constexpr (is_floating_point<Value>)
        {
            /// Not `std::any_of`: a loop without an early exit is vectorized.
            bool has_nan = false;
            for (size_t i = 0; i < count; ++i)
                has_nan |= isNaN(values[i]);
            if (has_nan)
            {
                addManyIf(values, count, [](size_t) { return true; });
                return;
            }
        }
        reserveForMore(count);
        array.insert_assume_reserved(values, values + count);
    }

    /// Adds the values where `(mask[i] != 0) == keep_nonzero`, skipping NaNs:
    /// an `-If` condition keeps non-zero rows, a null map keeps zero rows.
    template <bool keep_nonzero>
    void addManyFiltered(const Value * __restrict values, size_t count, const UInt8 * __restrict mask)
    {
        addManyIf(values, count, [mask](size_t i) { return (mask[i] != 0) == keep_nonzero; });
    }

    template <typename Weight>
    void add(const Value &, const Weight &)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method add with weight is not implemented for QuantileExact");
    }

    void merge(const QuantileExactBase & rhs)
    {
        /// Exact only into an empty state: merging many states into one would otherwise reallocate on every merge.
        if (array.empty())
            array.reserve_exact(rhs.array.size());
        array.insert(rhs.array.begin(), rhs.array.end());
    }

    void serialize(WriteBuffer & buf) const
    {
        size_t size = array.size();
        writeVarUInt(size, buf);
        writeArrayLittleEndian(array.data(), size, buf);
    }

    void deserialize(ReadBuffer & buf)
    {
        size_t size = 0;
        readVarUInt(size, buf);
        if (unlikely(size > QUANTILE_EXACT_MAX_ARRAY_SIZE))
            throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE,
                            "Too large array size (maximum: {})", QUANTILE_EXACT_MAX_ARRAY_SIZE);
        array.resize_exact(size);
        readArrayLittleEndian(array.data(), size, buf);
    }

    Value get(Float64 level)
    {
        auto derived = static_cast<Derived*>(this);
        return derived->getImpl(level);
    }

    void getMany(const Float64 * levels, const size_t * indices, size_t size, Value * result)
    {
        auto derived = static_cast<Derived*>(this);
        return derived->getManyImpl(levels, indices, size, result);
    }

private:
    /// Doubles the capacity as `push_back` does, starting from the inline capacity. Not `reserve`: it rounds up
    /// to a power of two bytes, so a batch could make the array larger than adding the same values one by one.
    void reserveForMore(size_t count)
    {
        size_t required = array.size() + count;
        size_t capacity = std::max<size_t>(array.capacity(), (bytes_in_arena + sizeof(Value) - 1) / sizeof(Value));
        while (capacity < required)
            capacity *= 2;
        array.reserve_exact(capacity);
    }

    /// Reserves only for the kept values, so rejected rows never grow the state.
    template <typename Keep>
    void addManyIf(const Value * __restrict values, size_t count, Keep && keep)
    {
        auto is_kept = [&](size_t i) { return static_cast<size_t>(!isNaN(values[i])) & static_cast<size_t>(keep(i)); };

        size_t size = array.size();
        if (array.capacity() - size < count)
        {
            /// The compaction writes every row at the next free slot, so it must end at a kept row to stay within the kept count.
            while (count > 0 && !is_kept(count - 1))
                --count;

            size_t kept = 0;
            for (size_t i = 0; i < count; ++i)
                kept += is_kept(i);
            if (kept == 0)
                return;
            reserveForMore(kept);
        }

        /// Every row is written at the next free slot before the check, so the array is sized to cover them all.
        array.resize_assume_reserved(std::min(array.capacity(), size + count));
        Value * __restrict out = array.data();
        for (size_t i = 0; i < count; ++i)
        {
            out[size] = values[i];
            size += is_kept(i);
        }
        array.resize_assume_reserved(size);
    }
};

/** Calculates quantile by collecting all values into array
  *  and applying n-th element (introselect) algorithm for the resulting array.
  *
  * It uses O(N) memory and it is very inefficient in case of high amount of identical values.
  * But it is very CPU efficient for not large datasets.
  */
template <typename Value>
struct QuantileExact : QuantileExactBase<Value, QuantileExact<Value>>
{
    using QuantileExactBase<Value, QuantileExact<Value>>::array;

    // Get the value of the `level` quantile. The level must be between 0 and 1.
    Value getImpl(Float64 level)
    {
        if (!array.empty())
        {
            size_t n = level < 1 ? static_cast<size_t>(level * static_cast<Float64>(array.size())) : (array.size() - 1);
            quantileExactNthElement(array.begin(), array.begin() + n, array.end());
            return array[n];
        }

        return std::numeric_limits<Value>::quiet_NaN();
    }

    /// Get the `size` values of `levels` quantiles. Write `size` results starting with `result` address.
    /// indices - an array of index levels such that the corresponding elements will go in ascending order.
    void getManyImpl(const Float64 * levels, const size_t * indices, size_t size, Value * result)
    {
        if (!array.empty())
        {
            size_t prev_n = 0;
            for (size_t i = 0; i < size; ++i)
            {
                auto level = levels[indices[i]];

                size_t n = level < 1 ? static_cast<size_t>(level * static_cast<Float64>(array.size())) : (array.size() - 1);
                quantileExactNthElement(array.begin() + prev_n, array.begin() + n, array.end());
                result[indices[i]] = array[n];
                prev_n = n;
            }
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
                result[i] = std::numeric_limits<Value>::quiet_NaN();
        }
    }
};

/// QuantileExactExclusive is equivalent to Excel PERCENTILE.EXC, R-6, SAS-4, SciPy-(0,0)
template <typename Value>
/// There are no virtual-like functions. So we don't inherit from QuantileExactBase.
struct QuantileExactExclusive : public QuantileExact<Value>
{
    using QuantileExact<Value>::array;

    /// Get the value of the `level` quantile. The level must be between 0 and 1 excluding bounds.
    Float64 getFloat(Float64 level)
    {
        if (!array.empty())
        {
            if (level == 0. || level == 1.)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "QuantileExactExclusive cannot interpolate for the percentiles 1 and 0");

            Float64 h = level * static_cast<Float64>(array.size() + 1);
            auto n = static_cast<size_t>(h);

            if (n >= array.size())
                return static_cast<Float64>(*std::max_element(array.begin(), array.end()));
            if (n < 1)
                return static_cast<Float64>(*std::min_element(array.begin(), array.end()));

            quantileExactNthElement(array.begin(), array.begin() + n - 1, array.end());
            auto * nth_elem = std::min_element(array.begin() + n, array.end());

            return quantileExactInterpolate(array[n - 1], *nth_elem, h - static_cast<Float64>(n));
        }

        return std::numeric_limits<Float64>::quiet_NaN();
    }

    void getManyFloat(const Float64 * levels, const size_t * indices, size_t size, Float64 * result)
    {
        if (!array.empty())
        {
            size_t prev_n = 0;
            for (size_t i = 0; i < size; ++i)
            {
                auto level = levels[indices[i]];
                if (level == 0. || level == 1.)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "QuantileExactExclusive cannot interpolate for the percentiles 1 and 0");

                Float64 h = level * static_cast<Float64>(array.size() + 1);
                auto n = static_cast<size_t>(h);

                if (n >= array.size())
                    result[indices[i]] = static_cast<Float64>(*std::max_element(array.begin(), array.end()));
                else if (n < 1)
                    result[indices[i]] = static_cast<Float64>(*std::min_element(array.begin(), array.end()));
                else
                {
                    quantileExactNthElement(array.begin() + prev_n, array.begin() + n - 1, array.end());
                    auto * nth_elem = std::min_element(array.begin() + n, array.end());

                    result[indices[i]] = quantileExactInterpolate(array[n - 1], *nth_elem, h - static_cast<Float64>(n));
                    prev_n = n - 1;
                }
            }
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
                result[i] = std::numeric_limits<Float64>::quiet_NaN();
        }
    }
};

/// QuantileExactInclusive is equivalent to Excel PERCENTILE and PERCENTILE.INC, R-7, SciPy-(1,1)
template <typename Value>
/// There are no virtual-like functions. So we don't inherit from QuantileExactBase.
struct QuantileExactInclusive : public QuantileExact<Value>
{
    using QuantileExact<Value>::array;

    /// Get the value of the `level` quantile. The level must be between 0 and 1 including bounds.
    Float64 getFloat(Float64 level)
    {
        if (!array.empty())
        {
            Float64 rank = level * static_cast<Float64>(array.size() - 1);
            auto n = static_cast<size_t>(rank) + 1;

            if (n >= array.size())
                return static_cast<Float64>(*std::max_element(array.begin(), array.end()));
            if (n < 1)
                return static_cast<Float64>(*std::min_element(array.begin(), array.end()));
            quantileExactNthElement(array.begin(), array.begin() + n - 1, array.end());
            auto * nth_elem = std::min_element(array.begin() + n, array.end());

            return quantileExactInterpolate(array[n - 1], *nth_elem, rank - static_cast<Float64>(n - 1));
        }

        return std::numeric_limits<Float64>::quiet_NaN();
    }

    void getManyFloat(const Float64 * levels, const size_t * indices, size_t size, Float64 * result)
    {
        if (!array.empty())
        {
            size_t prev_n = 0;
            for (size_t i = 0; i < size; ++i)
            {
                auto level = levels[indices[i]];

                Float64 rank = level * static_cast<Float64>(array.size() - 1);
                auto n = static_cast<size_t>(rank) + 1;

                if (n >= array.size())
                    result[indices[i]] = static_cast<Float64>(*std::max_element(array.begin(), array.end()));
                else if (n < 1)
                    result[indices[i]] = static_cast<Float64>(*std::min_element(array.begin(), array.end()));
                else
                {
                    quantileExactNthElement(array.begin() + prev_n, array.begin() + n - 1, array.end());
                    auto * nth_elem = std::min_element(array.begin() + n, array.end());

                    result[indices[i]] = quantileExactInterpolate(array[n - 1], *nth_elem, rank - static_cast<Float64>(n - 1));
                    prev_n = n - 1;
                }
            }
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
                result[i] = std::numeric_limits<Float64>::quiet_NaN();
        }
    }
};

// QuantileExactLow returns the low median of given data.
// Implementation is as per "medium_low" function from python:
// https://docs.python.org/3/library/statistics.html#statistics.median_low
template <typename Value>
struct QuantileExactLow : public QuantileExactBase<Value, QuantileExactLow<Value>>
{
    using QuantileExactBase<Value, QuantileExactLow<Value>>::array;

    Value getImpl(Float64 level)
    {
        if (!array.empty())
        {
            size_t n = 0;
            // if level is 0.5 then compute the "low" median of the sorted array
            // by the method of rounding.
            if (level == 0.5)
            {
                auto s = array.size();
                if (s % 2 == 1)
                {
                    n = static_cast<size_t>(floor(s / 2));
                }
                else
                {
                    n = static_cast<size_t>((floor(s / 2)) - 1);
                }
            }
            else
            {
                // else quantile is the nth index of the sorted array obtained by multiplying
                // level and size of array. Example if level = 0.1 and size of array is 10,
                // then return array[1].
                n = level < 1 ? static_cast<size_t>(level * static_cast<Float64>(array.size())) : (array.size() - 1);
            }
            quantileExactNthElement(array.begin(), array.begin() + n, array.end());
            return array[n];
        }
        return std::numeric_limits<Value>::quiet_NaN();
    }

    void getManyImpl(const Float64 * levels, const size_t * indices, size_t size, Value * result)
    {
        if (!array.empty())
        {
            size_t prev_n = 0;
            for (size_t i = 0; i < size; ++i)
            {
                auto level = levels[indices[i]];
                size_t n = 0;
                // if level is 0.5 then compute the "low" median of the sorted array
                // by the method of rounding.
                if (level == 0.5)
                {
                    auto s = array.size();
                    if (s % 2 == 1)
                    {
                        n = static_cast<size_t>(floor(s / 2));
                    }
                    else
                    {
                        n = static_cast<size_t>(floor((s / 2) - 1));
                    }
                }
                else
                {
                    // else quantile is the nth index of the sorted array obtained by multiplying
                    // level and size of array. Example if level = 0.1 and size of array is 10.
                    n = level < 1 ? static_cast<size_t>(level * static_cast<Float64>(array.size())) : (array.size() - 1);
                }
                quantileExactNthElement(array.begin() + prev_n, array.begin() + n, array.end());
                result[indices[i]] = array[n];
                prev_n = n;
            }
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
                result[i] = std::numeric_limits<Value>::quiet_NaN();
        }
    }
};

// QuantileExactLow returns the high median of given data.
// Implementation is as per "medium_high function from python:
// https://docs.python.org/3/library/statistics.html#statistics.median_high
template <typename Value>
struct QuantileExactHigh : public QuantileExactBase<Value, QuantileExactHigh<Value>>
{
    using QuantileExactBase<Value, QuantileExactHigh<Value>>::array;

    Value getImpl(Float64 level)
    {
        if (!array.empty())
        {
            size_t n = 0;
            // if level is 0.5 then compute the "high" median of the sorted array
            // by the method of rounding.
            if (level == 0.5)
            {
                auto s = array.size();
                n = static_cast<size_t>(floor(s / 2));
            }
            else
            {
                // else quantile is the nth index of the sorted array obtained by multiplying
                // level and size of array. Example if level = 0.1 and size of array is 10.
                n = level < 1 ? static_cast<size_t>(level * static_cast<Float64>(array.size())) : (array.size() - 1);
            }
            quantileExactNthElement(array.begin(), array.begin() + n, array.end());
            return array[n];
        }
        return std::numeric_limits<Value>::quiet_NaN();
    }

    void getManyImpl(const Float64 * levels, const size_t * indices, size_t size, Value * result)
    {
        if (!array.empty())
        {
            size_t prev_n = 0;
            for (size_t i = 0; i < size; ++i)
            {
                auto level = levels[indices[i]];
                size_t n = 0;
                // if level is 0.5 then compute the "high" median of the sorted array
                // by the method of rounding.
                if (level == 0.5)
                {
                    auto s = array.size();
                    n = static_cast<size_t>(floor(s / 2));
                }
                else
                {
                    // else quantile is the nth index of the sorted array obtained by multiplying
                    // level and size of array. Example if level = 0.1 and size of array is 10.
                    n = level < 1 ? static_cast<size_t>(level * static_cast<Float64>(array.size())) : (array.size() - 1);
                }
                quantileExactNthElement(array.begin() + prev_n, array.begin() + n, array.end());
                result[indices[i]] = array[n];
                prev_n = n;
            }
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
                result[i] = std::numeric_limits<Value>::quiet_NaN();
        }
    }
};

}
