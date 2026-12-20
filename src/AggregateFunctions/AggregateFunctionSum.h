#pragma once

#include <algorithm>
#include <cstring>
#include <memory>
#include <type_traits>

#include <IO/WriteHelpers.h>
#include <IO/ReadHelpers.h>

#include <DataTypes/DataTypesDecimal.h>
#include <Columns/ColumnVector.h>

#include <AggregateFunctions/IAggregateFunction.h>

#include "config.h"
#include <Common/TargetSpecific.h>
#include <base/wide_integer_impl.h>

#if USE_EMBEDDED_COMPILER
#    include <llvm/IR/IRBuilder.h>
#    include <llvm/IR/MDBuilder.h>
#    include <DataTypes/Native.h>
#endif

namespace DB
{
struct Settings;

/// `sum`, `avg` and `sumCount` add Decimal32 and Decimal64 values to Decimal128 totals.
///
/// A 128-bit addition writes both halves of the total, and the write of the high half depends on the carry out of
/// the low half: two dependent read-modify-writes of the aggregation state per row. A non-negative value is added to
/// the low half with one 64-bit addition, and the high half is incremented only on a carry, which is rare: the total
/// crosses a multiple of 2^64, or a negative total becomes non-negative. So the rows of a batch are added this way up
/// to the first row with a negative value, and that row and the rest of the batch with the 128-bit addition: running
/// totals of values of both signs cross zero often, so a write of the high half only when it changes would be a branch
/// that cannot be predicted. The compiled code does the same (see `IAggregateFunction::compileAddNonNegative`).
/// The total keeps the layout of a Decimal128, so reading, merging, serializing and finalizing it are unchanged.

ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW inline void addNonNegativeToDecimal128Total(Int128 & total, UInt64 value)
{
    UInt64 & low = total.items[Int128::_impl::little(0)];
    if (__builtin_add_overflow(low, value, &low)) [[unlikely]]
        ++total.items[Int128::_impl::little(1)];
}

/// The loop of `addBatch` (or of `addBatchWithNonNullPlaces`, if `places_are_non_null`) for a column of Decimal32 or
/// Decimal64 values: calls `add_row(place, value)` for the rows that are added, up to the first of them with a negative
/// value, and returns the number of that row, or `row_end`. The caller adds the rows from there with the 128-bit addition,
/// by calling the default loop without inlining it: inlined next to this loop, the default loop gets extra register copies
/// in every row in builds without LTO, where the 128-bit addition is a function call.
template <bool places_are_non_null, typename T, typename AddRow>
ALWAYS_INLINE size_t addDecimalsUntilNegative(
    size_t row_begin,
    size_t row_end,
    AggregateDataPtr * places,
    size_t place_offset,
    const IColumn ** columns,
    ssize_t if_argument_pos,
    AddRow && add_row)
{
    const T * values = assert_cast<const ColumnVectorOrDecimal<T> &>(*columns[0]).getData().data();

    if (if_argument_pos >= 0)
    {
        const UInt8 * flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();
        for (size_t i = row_begin; i < row_end; ++i)
        {
            if (!flags[i] || (!places_are_non_null && !places[i]))
                continue;
            if (values[i].value < 0) [[unlikely]]
                return i;
            add_row(places[i] + place_offset, static_cast<UInt64>(values[i].value));
        }
    }
    else
    {
        for (size_t i = row_begin; i < row_end; ++i)
        {
            if (!places_are_non_null && !places[i])
                continue;
            if (values[i].value < 0) [[unlikely]]
                return i;
            add_row(places[i] + place_offset, static_cast<UInt64>(values[i].value));
        }
    }
    return row_end;
}

#if USE_EMBEDDED_COMPILER

/// Compiles `addNonNegativeToDecimal128Total` of `value`, a non-negative Decimal32 or Decimal64, to the Decimal128 total
/// at `total_ptr`. The compiled loop uses it up to the first row with a negative value, and the 128-bit addition of
/// `compileAdd` after it (see `IAggregateFunction::compileAddNonNegative`).
inline void compileAddNonNegativeToDecimal128Total(llvm::IRBuilder<> & b, llvm::Value * total_ptr, llvm::Value * value)
{
    auto * int64_type = b.getInt64Ty();
    if (value->getType()->getIntegerBitWidth() < 64)
        value = b.CreateSExt(value, int64_type);

    auto * function = b.GetInsertBlock()->getParent();
    auto * carry_block = llvm::BasicBlock::Create(b.getContext(), "decimal128_total_carry", function);
    auto * next_block = llvm::BasicBlock::Create(b.getContext(), "decimal128_total_next", function);

    auto * low_ptr = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), total_ptr, Int128::_impl::little(0) * sizeof(UInt64));
    auto * high_ptr = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), total_ptr, Int128::_impl::little(1) * sizeof(UInt64));
    auto * sum_with_carry = b.CreateBinaryIntrinsic(llvm::Intrinsic::uadd_with_overflow, b.CreateLoad(int64_type, low_ptr), value);
    b.CreateStore(b.CreateExtractValue(sum_with_carry, {0}), low_ptr);
    b.CreateCondBr(b.CreateExtractValue(sum_with_carry, {1}), carry_block, next_block,
        llvm::MDBuilder(b.getContext()).createBranchWeights(1, 1U << 20));

    b.SetInsertPoint(carry_block);
    b.CreateStore(b.CreateAdd(b.CreateLoad(int64_type, high_ptr), llvm::ConstantInt::get(int64_type, 1)), high_ptr);
    b.CreateBr(next_block);

    b.SetInsertPoint(next_block);
}

#endif

/// Maps wide integer types to native builtin integer types for better performance in accumulation
template <typename T>
struct AccumulateResultType
{
    using type = T;
};

#if defined(__x86_64__)
/// Use Clang's builtin _BitInt(256) for Int256 accumulation on x86_64
template <>
struct AccumulateResultType<wide::integer<256, signed>>
{
    using type = wide::BitInt256;
};

template <>
struct AccumulateResultType<wide::integer<256, unsigned>>
{
    using type = wide::BitUInt256;
};
#endif

/// Uses addOverflow method (if available) to avoid UB for sumWithOverflow()
///
/// Since NO_SANITIZE_UNDEFINED works only for the function itself, without
/// callers, and in case of non-POD type (i.e. Decimal) you have overwritten
/// operator+=(), which will have UB.
template <typename T>
struct AggregateFunctionSumAddOverflowImpl
{
    static void NO_SANITIZE_UNDEFINED ALWAYS_INLINE add(T & lhs, const T & rhs)
    {
        lhs += rhs;
    }
};
template <typename DecimalNativeType>
struct AggregateFunctionSumAddOverflowImpl<Decimal<DecimalNativeType>>
{
    static void NO_SANITIZE_UNDEFINED ALWAYS_INLINE add(Decimal<DecimalNativeType> & lhs, const Decimal<DecimalNativeType> & rhs)
    {
        lhs.addOverflow(rhs);
    }
};

template <typename T>
struct AggregateFunctionSumData
{
    using AccumulateResult = typename AccumulateResultType<T>::type;
    using Impl = AggregateFunctionSumAddOverflowImpl<AccumulateResult>;
    AccumulateResult sum{};

    static constexpr AccumulateResult ALWAYS_INLINE toAccumulateResult(const T & value)
    {
#if defined(__x86_64__)
        if constexpr (std::is_same_v<T, wide::integer<256, signed>> || std::is_same_v<T, wide::integer<256, unsigned>>)
            return wide::toBitInt256(value);
        else
#endif
            return static_cast<AccumulateResult>(value);
    }

    void NO_SANITIZE_UNDEFINED ALWAYS_INLINE add(T value)
    {
        Impl::add(sum, toAccumulateResult(value));
    }

    /// On AArch64 clang-23 does not turn a sum of 8- or 16-bit integers into a 64-bit accumulator into a partial
    /// reduction (`udot`/`sdot` + `uadalp`) any more, and widens every element to 64 bits instead, which is twice as
    /// slow (https://github.com/llvm/llvm-project/pull/226226). Summing into a 32-bit accumulator over chunks short
    /// enough not to overflow it is vectorized with `udot`/`sdot` by every compiler, so the result is the same.
    template <typename Value>
    static constexpr bool use_narrow_accumulator =
#if defined(__aarch64__)
        is_integer<Value> && sizeof(Value) <= 2 && is_integer<T> && sizeof(AccumulateResult) == 8;
#else
        false;
#endif

    template <typename Value>
    using NarrowAccumulator = std::conditional_t<is_signed_v<Value>, Int32, UInt32>;

    /// The absolute value of a chunk sum stays below 2^31.
    template <typename Value>
    static constexpr size_t narrow_accumulator_chunk_size = 1ULL << (31 - 8 * sizeof(Value));

    /// `sum` and `sumIf` over Decimal32 and Decimal64 accumulate into Decimal128, and sumWithOverflow over them into the
    /// same type. The generic loop widens each row to the total's type and adds it as one value. Instead, sum the raw
    /// integers in 64-bit arithmetic, which vectorizes, and add the total once. The total is exact, or wraps modulo 2^N,
    /// so the result is the same bit for bit, including on overflow.
    template <typename Value>
    static constexpr bool sum_narrow_decimals = (std::is_same_v<Value, Decimal32> || std::is_same_v<Value, Decimal64>)
        && (std::is_same_v<T, Value> || std::is_same_v<T, Decimal128>);

    /// A row counts when `bool(condition)` differs from `add_if_zero`, as in the generic loop. Null maps may hold any
    /// nonzero byte for a NULL, so the byte must be converted to `bool` before the comparison.
    /// The unsigned partial sums and the total wrap around on purpose.
    template <typename Value, bool conditional, bool add_if_zero>
    static ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW NativeType<T> sumNarrowDecimals(const Value * __restrict ptr, const UInt8 * __restrict condition_map, size_t count)
    {
        using Native = NativeType<Value>;
        /// Unsigned arithmetic wraps modulo 2^N without undefined behaviour.
        using Total = make_unsigned_t<NativeType<T>>;
        /// At most 2^31 rows per chunk keeps the 64-bit partial sums below 2^63.
        constexpr size_t max_chunk = size_t(1) << 31;

        Total total = 0;
        while (count > 0)
        {
            const size_t chunk = std::min(count, max_chunk);
            if constexpr (sizeof(Native) == 4 || std::is_same_v<T, Value>)
            {
                /// Decimal32 aggregated into Decimal128. |value| <= 2^31, so a chunk sums to at most 2^62.
                /// Or Decimal32 or Decimal64 aggregated into a total of its own type, where the sum may wrap.
                using Partial = std::conditional_t<std::is_same_v<T, Value>, make_unsigned_t<Native>, Int64>;
                Partial partial = 0;
                for (size_t i = 0; i < chunk; ++i)
                {
                    Partial value = static_cast<Partial>(ptr[i].value);
                    if constexpr (conditional)
                        value &= -static_cast<Partial>(static_cast<bool>(condition_map[i]) != add_if_zero);
                    partial += value;
                }
                total += static_cast<Total>(partial);
            }
            else
            {
                /// Decimal64 aggregated into Decimal128. A chunk sums to at most 2^62 in `high` and below 2^63 in `low`.
                Int64 high = 0;
                UInt64 low = 0;
                for (size_t i = 0; i < chunk; ++i)
                {
                    Int64 value = ptr[i].value;
                    if constexpr (conditional)
                        value &= -static_cast<Int64>(static_cast<bool>(condition_map[i]) != add_if_zero);
                    high += value >> 32;
                    low += static_cast<UInt64>(value) & 0xFFFFFFFF;
                }
                total += (static_cast<Total>(high) << 32) + static_cast<Total>(low);
            }

            ptr += chunk;
            count -= chunk;
            if constexpr (conditional)
                condition_map += chunk;
        }
        return static_cast<NativeType<T>>(total);
    }

    /// Vectorized version
    MULTITARGET_FUNCTION_X86_V4(
    MULTITARGET_FUNCTION_HEADER(
    template <typename Value>
    void NO_SANITIZE_UNDEFINED NO_INLINE
    ), addManyImpl, MULTITARGET_FUNCTION_BODY((const Value * __restrict ptr, size_t start, size_t end) /// NOLINT
    {
        ptr += start;
        size_t count = end - start;
        const auto * end_ptr = ptr + count;

        if constexpr (sum_narrow_decimals<Value>)
        {
            Impl::add(sum, T(sumNarrowDecimals<Value, false, false>(ptr, nullptr, count)));
            return;
        }

        if constexpr (use_narrow_accumulator<Value>)
        {
            AccumulateResult local_sum{};
            while (ptr < end_ptr)
            {
                const auto * chunk_end = ptr + std::min<size_t>(end_ptr - ptr, narrow_accumulator_chunk_size<Value>);
                NarrowAccumulator<Value> chunk_sum = 0;
                for (; ptr < chunk_end; ++ptr)
                    chunk_sum += *ptr;
                local_sum += chunk_sum;
            }
            Impl::add(sum, local_sum);
            return;
        }
        else if constexpr (is_floating_point<T>)
        {
            /// Compiler cannot unroll this loop, do it manually.
            /// (at least for floats, most likely due to the lack of -fassociative-math)

            /// Something around the number of SSE registers * the number of elements fit in register.
            constexpr size_t unroll_count = 128 / sizeof(T);
            AccumulateResult partial_sums[unroll_count]{};

            const auto * unrolled_end = ptr + (count / unroll_count * unroll_count);

            while (ptr < unrolled_end)
            {
                for (size_t i = 0; i < unroll_count; ++i)
                    Impl::add(partial_sums[i], toAccumulateResult(static_cast<T>(ptr[i])));
                ptr += unroll_count;
            }

            for (size_t i = 0; i < unroll_count; ++i)
                Impl::add(sum, partial_sums[i]);
        }

        /// clang cannot vectorize the loop if accumulator is class member instead of local variable.
        AccumulateResult local_sum{};
        while (ptr < end_ptr)
        {
            Impl::add(local_sum, toAccumulateResult(static_cast<T>(*ptr)));
            ++ptr;
        }
        Impl::add(sum, local_sum);
    })
    )

    /// Vectorized version
    template <typename Value>
    void NO_INLINE addMany(const Value * __restrict ptr, size_t start, size_t end)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            addManyImpl_x86_64_v4(ptr, start, end);
            return;
        }
#endif

        addManyImpl(ptr, start, end);
    }

    MULTITARGET_FUNCTION_X86_V4(
    MULTITARGET_FUNCTION_HEADER(
    template <typename Value, bool add_if_zero>
    void NO_SANITIZE_UNDEFINED NO_INLINE
    ), addManyConditionalInternalImpl, MULTITARGET_FUNCTION_BODY((const Value * __restrict ptr, const UInt8 * __restrict condition_map, size_t start, size_t end) /// NOLINT
    {
        ptr += start;
        condition_map += start;
        size_t count = end - start;
        const auto * end_ptr = ptr + count;

        if constexpr (sum_narrow_decimals<Value>)
        {
            Impl::add(sum, T(sumNarrowDecimals<Value, true, add_if_zero>(ptr, condition_map, count)));
            return;
        }

        if constexpr (use_narrow_accumulator<Value>)
        {
            AccumulateResult local_sum{};
            while (ptr < end_ptr)
            {
                const auto * chunk_end = ptr + std::min<size_t>(end_ptr - ptr, narrow_accumulator_chunk_size<Value>);
                NarrowAccumulator<Value> chunk_sum = 0;
                for (; ptr < chunk_end; ++ptr, ++condition_map)
                    chunk_sum += static_cast<NarrowAccumulator<Value>>(*ptr) * static_cast<NarrowAccumulator<Value>>(!*condition_map == add_if_zero);
                local_sum += chunk_sum;
            }
            Impl::add(sum, local_sum);
            return;
        }
        else if constexpr ((is_integer<T> || is_decimal<T>) && !is_over_big_int<T>)
        {
            /// For integers we can vectorize the operation if we replace the null check using a multiplication (by 0 for null, 1 for not null)
            /// https://quick-bench.com/q/MLTnfTvwC2qZFVeWHfOBR3U7a8I
            AccumulateResult local_sum{};
            while (ptr < end_ptr)
            {
                AccumulateResult multiplier = !*condition_map == add_if_zero;
                Impl::add(local_sum, toAccumulateResult(static_cast<T>(*ptr)) * multiplier);
                ++ptr;
                ++condition_map;
            }
            Impl::add(sum, local_sum);
            return;
        }
        else if constexpr (is_over_big_int<T>)
        {
            const uint64_t masks[2] = {0, ~0ULL};
            AccumulateResult local_sum{};
            for (size_t i = 0; i < count; ++i)
            {
                uint8_t flag = (static_cast<bool>(condition_map[i]) != add_if_zero);

                AccumulateResult mask{};
                std::memset(&mask, static_cast<int>(masks[flag]), sizeof(AccumulateResult));

                Impl::add(local_sum, toAccumulateResult(static_cast<T>(ptr[i])) & mask);
            }
            Impl::add(sum, local_sum);
            return;
        }
        else if constexpr (is_floating_point<T> && (sizeof(Value) == 4 || sizeof(Value) == 8))
        {
            /// For floating point we use a similar trick as above, except that now we reinterpret the floating point number as an unsigned
            /// integer of the same size and use a mask instead (0 to discard, 0xFF..FF to keep)
            using EquivalentInteger = typename std::conditional_t<sizeof(Value) == 4, UInt32, UInt64>;

            constexpr size_t unroll_count = 128 / sizeof(T);
            AccumulateResult partial_sums[unroll_count]{};

            const auto * unrolled_end = ptr + (count / unroll_count * unroll_count);

            while (ptr < unrolled_end)
            {
                for (size_t i = 0; i < unroll_count; ++i)
                {
                    EquivalentInteger value;
                    memcpy(&value, &ptr[i], sizeof(Value));
                    value &= (!condition_map[i] != add_if_zero) - 1;
                    Value d;
                    memcpy(&d, &value, sizeof(Value));
                    Impl::add(partial_sums[i], toAccumulateResult(static_cast<T>(d)));
                }
                ptr += unroll_count;
                condition_map += unroll_count;
            }

            for (size_t i = 0; i < unroll_count; ++i)
                Impl::add(sum, partial_sums[i]);
        }

        AccumulateResult local_sum{};
        while (ptr < end_ptr)
        {
            if (!*condition_map == add_if_zero)
                Impl::add(local_sum, toAccumulateResult(static_cast<T>(*ptr)));
            ++ptr;
            ++condition_map;
        }
        Impl::add(sum, local_sum);
    })
    )

    /// Vectorized version
    template <typename Value, bool add_if_zero>
    void NO_INLINE addManyConditionalInternal(const Value * __restrict ptr, const UInt8 * __restrict condition_map, size_t start, size_t end)
    {
#if USE_X86_64_MULTITARGET_CODE
        if (isArchSupported(TargetArch::x86_64_v4))
        {
            addManyConditionalInternalImpl_x86_64_v4<Value, add_if_zero>(ptr, condition_map, start, end);
            return;
        }
#endif

        addManyConditionalInternalImpl<Value, add_if_zero>(ptr, condition_map, start, end);
    }

    template <typename Value>
    void ALWAYS_INLINE addManyNotNull(const Value * __restrict ptr, const UInt8 * __restrict null_map, size_t start, size_t end)
    {
        return addManyConditionalInternal<Value, true>(ptr, null_map, start, end);
    }

    template <typename Value>
    void ALWAYS_INLINE addManyConditional(const Value * __restrict ptr, const UInt8 * __restrict cond_map, size_t start, size_t end)
    {
        return addManyConditionalInternal<Value, false>(ptr, cond_map, start, end);
    }

    void NO_SANITIZE_UNDEFINED merge(const AggregateFunctionSumData & rhs)
    {
        Impl::add(sum, rhs.sum);
    }

    static constexpr size_t serialized_size_bound = sizeof(AccumulateResult);

    /// `out` is either a WriteBuffer or a raw `char *` cursor; both are advanced past the state.
    template <typename Out>
    void write(Out & out) const
    {
        writeBinaryLittleEndian(sum, out);
    }

    void read(ReadBuffer & buf)
    {
        readBinaryLittleEndian(sum, buf);
    }

    [[nodiscard]] T get() const
    {
#if defined(__x86_64__)
        if constexpr (std::is_same_v<AccumulateResult, wide::BitInt256> || std::is_same_v<AccumulateResult, wide::BitUInt256>)
            return wide::fromBitInt256(sum);
        else
#endif
        if constexpr (std::is_same_v<AccumulateResult, __int128>|| std::is_same_v<AccumulateResult, unsigned __int128>)
            return *reinterpret_cast<const T*>(&sum);
        else
            return static_cast<T>(sum);
    }

};

template <typename T>
struct AggregateFunctionSumKahanData
{
    static_assert(is_floating_point<T>,
        "It doesn't make sense to use Kahan Summation algorithm for non floating point types");

    T sum{};
    T compensation{};

    template <typename Value>
    void ALWAYS_INLINE addImpl(Value value, T & out_sum, T & out_compensation)
    {
        auto compensated_value = static_cast<T>(value) - out_compensation;
        auto new_sum = out_sum + compensated_value;
        out_compensation = (new_sum - out_sum) - compensated_value;
        out_sum = new_sum;
    }

    void ALWAYS_INLINE add(T value)
    {
        addImpl(value, sum, compensation);
    }

    /// Vectorized version
    template <typename Value>
    void NO_INLINE addMany(const Value * __restrict ptr, size_t start, size_t end)
    {
        /// Less than in ordinary sum, because the algorithm is more complicated and too large loop unrolling is questionable.
        /// But this is just a guess.
        constexpr size_t unroll_count = 4;
        T partial_sums[unroll_count]{};
        T partial_compensations[unroll_count]{};

        ptr += start;
        size_t count = end - start;

        const auto * end_ptr = ptr + count;
        const auto * unrolled_end = ptr + (count / unroll_count * unroll_count);

        while (ptr < unrolled_end)
        {
            for (size_t i = 0; i < unroll_count; ++i)
                addImpl(ptr[i], partial_sums[i], partial_compensations[i]);
            ptr += unroll_count;
        }

        for (size_t i = 0; i < unroll_count; ++i)
            mergeImpl(sum, compensation, partial_sums[i], partial_compensations[i]);

        while (ptr < end_ptr)
        {
            addImpl(*ptr, sum, compensation);
            ++ptr;
        }
    }

    template <typename Value, bool add_if_zero>
    void NO_INLINE addManyConditionalInternal(const Value * __restrict ptr, const UInt8 * __restrict condition_map, size_t start, size_t end)
    {
        constexpr size_t unroll_count = 4;
        T partial_sums[unroll_count]{};
        T partial_compensations[unroll_count]{};

        ptr += start;
        condition_map += start;
        size_t count = end - start;

        const auto * end_ptr = ptr + count;
        const auto * unrolled_end = ptr + (count / unroll_count * unroll_count);

        while (ptr < unrolled_end)
        {
            for (size_t i = 0; i < unroll_count; ++i)
                if ((!condition_map[i]) == add_if_zero)
                    addImpl(ptr[i], partial_sums[i], partial_compensations[i]);
            ptr += unroll_count;
            condition_map += unroll_count;
        }

        for (size_t i = 0; i < unroll_count; ++i)
            mergeImpl(sum, compensation, partial_sums[i], partial_compensations[i]);

        while (ptr < end_ptr)
        {
            if ((!*condition_map) == add_if_zero)
                addImpl(*ptr, sum, compensation);
            ++ptr;
            ++condition_map;
        }
    }

    template <typename Value>
    void ALWAYS_INLINE addManyNotNull(const Value * __restrict ptr, const UInt8 * __restrict null_map, size_t start, size_t end)
    {
        return addManyConditionalInternal<Value, true>(ptr, null_map, start, end);
    }

    template <typename Value>
    void ALWAYS_INLINE addManyConditional(const Value * __restrict ptr, const UInt8 * __restrict cond_map, size_t start, size_t end)
    {
        return addManyConditionalInternal<Value, false>(ptr, cond_map, start, end);
    }

    void ALWAYS_INLINE mergeImpl(T & to_sum, T & to_compensation, T from_sum, T from_compensation)
    {
        auto raw_sum = to_sum + from_sum;
        auto rhs_compensated = raw_sum - to_sum;
        /// Kahan summation is tricky because it depends on non-associativity of float arithmetic.
        /// Do not simplify this expression if you are not sure.
        auto compensations = ((from_sum - rhs_compensated) + (to_sum - (raw_sum - rhs_compensated))) + compensation + from_compensation;
        to_sum = raw_sum + compensations;
        to_compensation = compensations - (to_sum - raw_sum);
    }

    void merge(const AggregateFunctionSumKahanData & rhs)
    {
        mergeImpl(sum, compensation, rhs.sum, rhs.compensation);
    }

    static constexpr size_t serialized_size_bound = sizeof(T) * 2;

    /// `out` is either a WriteBuffer or a raw `char *` cursor; both are advanced past the state.
    template <typename Out>
    void write(Out & out) const
    {
        writeBinary(sum, out);
        writeBinary(compensation, out);
    }

    void read(ReadBuffer & buf)
    {
        readBinary(sum, buf);
        readBinary(compensation, buf);
    }

    [[nodiscard]] T get() const
    {
        return sum;
    }
};


enum AggregateFunctionSumType
{
    AggregateFunctionTypeSum,
    AggregateFunctionTypeSumWithOverflow,
    AggregateFunctionTypeSumKahan,
};
/// Counts the sum of the numbers.
template <typename T, typename TResult, typename Data, AggregateFunctionSumType Type>
class AggregateFunctionSum final : public IAggregateFunctionDataHelperWithLookupTable8<Data, AggregateFunctionSum<T, TResult, Data, Type>>
{
public:
    static constexpr bool DateTime64Supported = false;

    using ColVecType = ColumnVectorOrDecimal<T>;
    using ResultType = TResult;
    using Base = IAggregateFunctionDataHelperWithLookupTable8<Data, AggregateFunctionSum<T, TResult, Data, Type>>;

    /// `sum` of Decimal32 and Decimal64 adds the non-negative values before the first negative one in a batch with `addNonNegativeToDecimal128Total`.
    static constexpr bool add_non_negative_rows_narrow = (std::is_same_v<T, Decimal32> || std::is_same_v<T, Decimal64>)
        && std::is_same_v<Data, AggregateFunctionSumData<Decimal128>>;

    [[nodiscard]] String getName() const override
    {
        if constexpr (Type == AggregateFunctionTypeSum)
            return "sum";
        else if constexpr (Type == AggregateFunctionTypeSumWithOverflow)
            return "sumWithOverflow";
        else if constexpr (Type == AggregateFunctionTypeSumKahan)
            return "sumKahan";
    }

    explicit AggregateFunctionSum(const DataTypes & argument_types_)
        : IAggregateFunctionDataHelperWithLookupTable8<Data, AggregateFunctionSum<T, TResult, Data, Type>>(argument_types_, {}, createResultType(0))
    {}

    AggregateFunctionSum(const IDataType & data_type, const DataTypes & argument_types_)
        : IAggregateFunctionDataHelperWithLookupTable8<Data, AggregateFunctionSum<T, TResult, Data, Type>>(argument_types_, {}, createResultType(getDecimalScale(data_type)))
    {}

    /// For result types that are backed by `TResult` but are not `TResult` itself, such as the
    /// `Interval` data types, which are backed by `Int64`.
    AggregateFunctionSum(const DataTypes & argument_types_, const DataTypePtr & result_type_)
        : IAggregateFunctionDataHelperWithLookupTable8<Data, AggregateFunctionSum<T, TResult, Data, Type>>(argument_types_, {}, result_type_)
    {}

    static DataTypePtr createResultType(UInt32 scale_)
    {
        if constexpr (!is_decimal<T>)
            return make_intrusive<DataTypeNumber<TResult>>();
        else
        {
            using DataType = DataTypeDecimal<TResult>;
            return make_intrusive<DataType>(static_cast<UInt32>(DataType::maxPrecision()), scale_);
        }
    }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    /// The sum of unsigned integers qualifies for the `Subadditive` bound: the merged value is
    /// the modular sum of the partial values, which never exceeds their saturating sum - even
    /// when the accumulator wraps around. Signed and floating-point sums do not qualify
    /// (negative addends break the bound), and neither do the decimal and wide-integer results
    /// (the bound's arithmetic works on `UInt64` values).
    [[nodiscard]] MergedValueBound getMergedValueBound() const override
    {
        if constexpr (is_unsigned_v<T> && std::is_same_v<TResult, UInt64>)
            return MergedValueBound::Subadditive;
        return MergedValueBound::Unknown;
    }

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const override
    {
        const auto & column = assert_cast<const ColVecType &>(*columns[0]);
        this->data(place).add(static_cast<TResult>(column.getData()[row_num]));
    }

    void addBatch( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        if constexpr (add_non_negative_rows_narrow)
        {
            row_begin = addDecimalsUntilNegative<false, T>(row_begin, row_end, places, place_offset, columns, if_argument_pos,
                [](AggregateDataPtr place, UInt64 value) { addNonNegativeToDecimal128Total(AggregateFunctionSum::data(place).sum.value, value); });
            /// Not inlined, see `addDecimalsUntilNegative`.
            if (row_begin != row_end)
                [[clang::noinline]] Base::addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
        }
        else
            Base::addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void addBatchWithNonNullPlaces( /// NOLINT
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena,
        ssize_t if_argument_pos = -1) const override
    {
        if constexpr (add_non_negative_rows_narrow)
        {
            row_begin = addDecimalsUntilNegative<true, T>(row_begin, row_end, places, place_offset, columns, if_argument_pos,
                [](AggregateDataPtr place, UInt64 value) { addNonNegativeToDecimal128Total(AggregateFunctionSum::data(place).sum.value, value); });
            /// Not inlined, see `addDecimalsUntilNegative`.
            if (row_begin != row_end)
                [[clang::noinline]] Base::addBatchWithNonNullPlaces(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
        }
        else
            Base::addBatchWithNonNullPlaces(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena *,
        ssize_t if_argument_pos) const override
    {
        const auto & column = assert_cast<const ColVecType &>(*columns[0]);
        if (if_argument_pos >= 0)
        {
            const auto & flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            this->data(place).addManyConditional(column.getData().data(), flags.data(), row_begin, row_end);
        }
        else
        {
            this->data(place).addMany(column.getData().data(), row_begin, row_end);
        }
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena *,
        ssize_t if_argument_pos)
        const override
    {
        const auto & column = assert_cast<const ColVecType &>(*columns[0]);
        if (if_argument_pos >= 0)
        {
            /// Merge the 2 sets of flags (null and if) into a single one. This allows us to use parallelizable sums when available
            const auto * if_flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();
            const size_t span = row_end - row_begin;
            auto final_flags = std::make_unique_for_overwrite<UInt8[]>(span);
            for (size_t i = row_begin; i < row_end; ++i)
                final_flags[i - row_begin] = (!null_map[i]) & !!if_flags[i];

            this->data(place).addManyConditional(column.getData().data() + row_begin, final_flags.get(), 0, span);
        }
        else
        {
            this->data(place).addManyNotNull(column.getData().data(), null_map, row_begin, row_end);
        }
    }

    void addManyDefaults(
        AggregateDataPtr __restrict /*place*/,
        const IColumn ** /*columns*/,
        size_t /*length*/,
        Arena * /*arena*/) const override
    {
    }

    void addBatchSparse(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr * places,
        size_t place_offset,
        const IColumn ** columns,
        Arena * arena) const override
    {
        const auto & column_sparse = assert_cast<const ColumnSparse &>(*columns[0]);
        const auto * values = &column_sparse.getValuesColumn();
        const auto & offsets = column_sparse.getOffsetsData();

        size_t from = std::lower_bound(offsets.begin(), offsets.end(), row_begin) - offsets.begin();
        size_t to = std::lower_bound(offsets.begin(), offsets.end(), row_end) - offsets.begin();

        for (size_t i = from; i < to; ++i)
            if (places[offsets[i]])
                add(places[offsets[i]] + place_offset, &values, i + 1, arena);
    }

    void mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        this->data(place).merge(this->data(rhs));
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        this->data(place).write(buf);
    }

    [[nodiscard]] std::optional<size_t> getSerializedSizeBound(std::optional<size_t> /* version */) const override
    {
        return Data::serialized_size_bound;
    }

    char * serializeToMemory(ConstAggregateDataPtr __restrict place, char * dst, std::optional<size_t> /* version */) const override
    {
        this->data(place).write(dst);
        return dst;
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        this->data(place).read(buf);
    }

    void setSumAndCount(AggregateDataPtr __restrict place, const Field & sum, UInt64 /*count*/) const override
    {
        if constexpr (is_decimal<TResult>)
            this->data(place).add(sum.safeGet<DecimalField<TResult>>().getValue());
        else
            this->data(place).add(static_cast<TResult>(sum.safeGet<NearestFieldType<TResult>>()));
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        castColumnToResult(to).getData().push_back(this->data(place).get());
    }

#if USE_EMBEDDED_COMPILER

    [[nodiscard]] bool isCompilable() const override
    {
        if constexpr (Type == AggregateFunctionTypeSumKahan)
            return false;

        bool can_be_compiled = true;

        for (const auto & argument_type : this->argument_types)
            can_be_compiled &= canBeNativeType(*argument_type);

        auto return_type = this->getResultType();
        can_be_compiled &= canBeNativeType(*return_type);

        return can_be_compiled;
    }

    void compileCreate(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        auto * return_type = toNativeType(b, this->getResultType());
        auto * aggregate_sum_ptr = aggregate_data_ptr;

        b.CreateStore(llvm::Constant::getNullValue(return_type), aggregate_sum_ptr)->setAlignment(llvm::Align(this->alignOfData()));
    }

    void compileAdd(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, const ValuesWithType & arguments) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        auto * return_type = toNativeType(b, this->getResultType());

        auto * sum_value_ptr = aggregate_data_ptr;
        auto * sum_value = b.CreateLoad(return_type, sum_value_ptr);
        sum_value->setAlignment(llvm::Align(this->alignOfData()));

        auto * value_cast_to_result = nativeCast(b, arguments[0], this->getResultType());
        auto * sum_result_value = sum_value->getType()->isIntegerTy() ? b.CreateAdd(sum_value, value_cast_to_result) : b.CreateFAdd(sum_value, value_cast_to_result);

        b.CreateStore(sum_result_value, sum_value_ptr)->setAlignment(llvm::Align(this->alignOfData()));
    }

    [[nodiscard]] bool hasCompileAddNonNegative() const override { return add_non_negative_rows_narrow; }

    void compileAddNonNegative(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, const ValuesWithType & arguments) const override
    {
        if constexpr (add_non_negative_rows_narrow)
            compileAddNonNegativeToDecimal128Total(static_cast<llvm::IRBuilder<> &>(builder), aggregate_data_ptr, arguments[0].value);
        else
            compileAdd(builder, aggregate_data_ptr, arguments);
    }

    void compileMerge(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        auto * return_type = toNativeType(b, this->getResultType());

        auto * sum_value_dst_ptr = aggregate_data_dst_ptr;
        auto * sum_value_dst = b.CreateLoad(return_type, sum_value_dst_ptr);
        sum_value_dst->setAlignment(llvm::Align(this->alignOfData()));

        auto * sum_value_src_ptr = aggregate_data_src_ptr;
        auto * sum_value_src = b.CreateLoad(return_type, sum_value_src_ptr);
        sum_value_src->setAlignment(llvm::Align(this->alignOfData()));

        auto * sum_return_value = sum_value_dst->getType()->isIntegerTy() ? b.CreateAdd(sum_value_dst, sum_value_src) : b.CreateFAdd(sum_value_dst, sum_value_src);
        b.CreateStore(sum_return_value, sum_value_dst_ptr)->setAlignment(llvm::Align(this->alignOfData()));
    }

    llvm::Value * compileGetResult(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        auto * return_type = toNativeType(b, this->getResultType());
        auto * sum_value_ptr = aggregate_data_ptr;

        auto * res = b.CreateLoad(return_type, sum_value_ptr);
        res->setAlignment(llvm::Align(this->alignOfData()));
        return res;
    }

#endif

private:
    static constexpr auto & castColumnToResult(IColumn & to)
    {
        if constexpr (is_decimal<T>)
            return assert_cast<ColumnDecimal<TResult> &>(to);
        else
            return assert_cast<ColumnVector<TResult> &>(to);
    }
};

}
