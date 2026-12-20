#pragma once

#include <cmath>
#include <type_traits>
#include <Columns/ColumnsNumber.h>
#include <Columns/ColumnsCommon.h>
#include <Core/DecimalFunctions.h>
#include <Core/callOnTypeIndex.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/IDataType.h>
#include <Functions/FunctionsRound.h>
#include <DataTypes/DataTypeNullable.h>
#include <AggregateFunctions/IAggregateFunction.h>
#include <AggregateFunctions/AggregateFunctionSum.h>

#include "config.h"

#if USE_EMBEDDED_COMPILER
#    include <llvm/IR/IRBuilder.h>
#    include <DataTypes/Native.h>
#endif

namespace DB
{

/// Convert Float64 avg result to target type with rounding
/// Returns 0 for NaN (empty set case)
template <typename ValueType>
ValueType avgResultToValue(Float64 v, UInt32 scale = 0)
{
    if (std::isnan(v))
        return ValueType(0);

    using ResultNativeType = NativeType<ValueType>;

    /// The exact average always lies within the range of the inputs, but the Float64 computation
    /// is inexact: for inputs near the bounds of the native type it can land on a value the type
    /// cannot represent (2^63 exactly for Int64 at the upper bound), and the cast would be
    /// undefined behavior. Clamp to the representable range instead.
    const auto saturating_cast = [](Float64 rounded)
    {
        if (rounded >= static_cast<Float64>(std::numeric_limits<ResultNativeType>::max()))
            return std::numeric_limits<ResultNativeType>::max();
        if (rounded <= static_cast<Float64>(std::numeric_limits<ResultNativeType>::lowest()))
            return std::numeric_limits<ResultNativeType>::lowest();
        return static_cast<ResultNativeType>(rounded);
    };

    if constexpr (is_decimal<ValueType>)
    {
        const auto mult = DecimalUtils::scaleMultiplier<ValueType>(scale);
        const Float64 scaled = v * static_cast<Float64>(mult);
        return ValueType(saturating_cast(roundWithMode(scaled, RoundingMode::Round)));
    }
    else
    {
        return ValueType(saturating_cast(roundWithMode(v, RoundingMode::Round)));
    }
}

/// Divide an exact integer numerator by a positive integer denominator, rounding half to even
/// (matching `nearbyint` used by the Float64 path), and clamp the quotient to the result's
/// native range. The quotient can be out of that range only if the accumulated sum itself has
/// overflowed (and the result is garbage anyway); the clamp keeps the value representable.
template <typename ResultNativeType, typename WideType>
ResultNativeType divideRoundHalfToEvenClamped(WideType num, WideType den)
{
    WideType quotient = num / den;
    const WideType remainder = num - quotient * den;

    WideType abs_remainder = remainder;
    if constexpr (std::numeric_limits<WideType>::is_signed)
        if (remainder < 0)
            abs_remainder = -remainder;

    /// 2 * |remainder| <=> den, written without the doubling so it cannot overflow WideType.
    const WideType gap = den - abs_remainder;
    if (abs_remainder > gap || (abs_remainder == gap && (quotient & 1) != 0))
    {
        if constexpr (std::numeric_limits<WideType>::is_signed)
            quotient += (num < 0 ? -1 : 1);
        else
            ++quotient;
    }

    if (quotient > WideType(std::numeric_limits<ResultNativeType>::max()))
        return std::numeric_limits<ResultNativeType>::max();
    if constexpr (std::numeric_limits<WideType>::is_signed)
        if (quotient < WideType(std::numeric_limits<ResultNativeType>::lowest()))
            return std::numeric_limits<ResultNativeType>::lowest();

    return static_cast<ResultNativeType>(quotient);
}

/// Convert an exact integer numerator and denominator of avg to an integer-backed result type
/// (Date/DateTime/Time and their 64-bit variants), rounding the quotient in integer space.
/// The Float64 division loses precision for values above 2^53 (e.g. nanosecond DateTime64 ticks),
/// so rounding its result cannot restore the exact average. Returns 0 (the epoch) for the
/// empty set.
template <typename ValueType, typename Numerator, typename Denominator>
ValueType avgResultToValueExact(const Numerator & numerator, Denominator denominator)
{
    using ResultNativeType = NativeType<ValueType>;
    using NumeratorNativeType = NativeType<Numerator>;

    if (denominator == 0)
        return ValueType(0);

    /// This conversion runs once per aggregation key, so it must be cheap: the division runs in
    /// the narrowest arithmetic that fits the numerator. UInt64/Int64 sums of days/seconds
    /// divide natively; Decimal128 sums of DateTime64/Time64 ticks need the compiler's 128-bit
    /// arithmetic, which is still several times faster than Int256, whose operations are
    /// emitted as out-of-line calls.
    if constexpr (sizeof(NumeratorNativeType) <= 8)
    {
        if constexpr (!std::numeric_limits<NumeratorNativeType>::is_signed)
        {
            return ValueType(divideRoundHalfToEvenClamped<ResultNativeType>(
                static_cast<NumeratorNativeType>(numerator), static_cast<NumeratorNativeType>(denominator)));
        }
        else
        {
            /// A signed division needs the denominator to fit the signed range, which always
            /// holds for a row count; otherwise fall through to the 128-bit division.
            if (denominator <= static_cast<Denominator>(std::numeric_limits<NumeratorNativeType>::max())) [[likely]]
                return ValueType(divideRoundHalfToEvenClamped<ResultNativeType>(
                    static_cast<NumeratorNativeType>(numerator), static_cast<NumeratorNativeType>(denominator)));
        }
    }

    if constexpr (sizeof(NumeratorNativeType) <= 16)
    {
        using CompilerInt128 = __int128;
        CompilerInt128 num = 0;
        if constexpr (is_decimal<Numerator>)
            num = static_cast<CompilerInt128>(numerator.value);
        else
            num = numerator;
        return ValueType(divideRoundHalfToEvenClamped<ResultNativeType>(num, static_cast<CompilerInt128>(denominator)));
    }
    else
    {
        Int256 num;
        if constexpr (is_decimal<Numerator>)
            num = numerator.value;
        else
            num = numerator;
        return ValueType(divideRoundHalfToEvenClamped<ResultNativeType>(num, Int256(denominator)));
    }
}

struct Settings;

template <typename T> constexpr bool DecimalOrExtendedInt =
    is_decimal<T>
    || std::is_same_v<T, Int128>
    || std::is_same_v<T, Int256>
    || std::is_same_v<T, Int512>
    || std::is_same_v<T, UInt128>
    || std::is_same_v<T, UInt256>
    || std::is_same_v<T, UInt512>;

/**
 * Helper class to encapsulate values conversion for avg and avgWeighted.
 */
template <typename Numerator, typename Denominator>
struct AvgFraction
{
    Numerator numerator{0};
    Denominator denominator{0};

    /// Allow division by zero as sometimes we need to return NaN.
    /// Invoked only is either Numerator or Denominator are Decimal.
    [[nodiscard]] Float64 NO_SANITIZE_UNDEFINED divideIfAnyDecimal(UInt32 num_scale, UInt32 denom_scale [[maybe_unused]]) const
    {
        Float64 numerator_float = 0;
        if constexpr (is_decimal<Numerator>)
            numerator_float = DecimalUtils::convertTo<Float64>(numerator, num_scale);
        else
            numerator_float = numerator;

        Float64 denominator_float = 0;
        if constexpr (is_decimal<Denominator>)
            denominator_float = DecimalUtils::convertTo<Float64>(denominator, denom_scale);
        else
            denominator_float = static_cast<Float64>(denominator);

        return numerator_float / denominator_float;
    }

    [[nodiscard]] Float64 NO_SANITIZE_UNDEFINED divide() const
    {
        if constexpr (DecimalOrExtendedInt<Denominator>) /// if extended int
            return static_cast<Float64>(numerator) / static_cast<Float64>(denominator);
        else
            return static_cast<Float64>(numerator) / static_cast<Float64>(denominator);
    }
};


/**
 * @tparam Derived When deriving from this class, use the child class name as in CRTP, e.g.
 *         class Self : Agg<char, bool, bool, Self>.
 */
template <typename TNumerator, typename TDenominator, typename Derived>
class AggregateFunctionAvgBase : public
        IAggregateFunctionDataHelper<AvgFraction<TNumerator, TDenominator>, Derived>
{
public:
    using Base = IAggregateFunctionDataHelper<AvgFraction<TNumerator, TDenominator>, Derived>;
    using Numerator = TNumerator;
    using Denominator = TDenominator;
    using Fraction = AvgFraction<Numerator, Denominator>;

    explicit AggregateFunctionAvgBase(const DataTypes & argument_types_,
                                      UInt32 num_scale_ = 0, UInt32 denom_scale_ = 0)
        : Base(argument_types_, {}, createResultType())
        , num_scale(num_scale_)
        , denom_scale(denom_scale_)
    {}

    AggregateFunctionAvgBase(const DataTypes & argument_types_, const DataTypePtr & result_type_,
                             UInt32 num_scale_ = 0, UInt32 denom_scale_ = 0)
        : Base(argument_types_, {}, result_type_)
        , num_scale(num_scale_)
        , denom_scale(denom_scale_)
    {}

    [[nodiscard]] DataTypePtr createResultType() const { return make_intrusive<DataTypeNumber<Float64>>(); }

    [[nodiscard]] bool allocatesMemoryInArena() const override { return false; }

    void NO_SANITIZE_UNDEFINED mergeImpl(AggregateDataPtr __restrict place, ConstAggregateDataPtr rhs, Arena *) const override
    {
        this->data(place).numerator += this->data(rhs).numerator;
        this->data(place).denominator += this->data(rhs).denominator;
    }

    void serialize(ConstAggregateDataPtr __restrict place, WriteBuffer & buf, std::optional<size_t> /* version */) const override
    {
        writeBinaryLittleEndian(this->data(place).numerator, buf);

        if constexpr (std::is_unsigned_v<Denominator>)
            writeVarUInt(this->data(place).denominator, buf);
        else /// Floating point denominator type can be used
            writeBinary(this->data(place).denominator, buf);
    }

    /// final: AggregateFunctionAvg is not final (AggregateFunctionSumCount derives from it), so the
    /// batch loop can only devirtualize these if the methods themselves are.
    [[nodiscard]] std::optional<size_t> getSerializedSizeBound(std::optional<size_t> /* version */) const final
    {
        return sizeof(Numerator) + (std::is_unsigned_v<Denominator> ? VAR_UINT_MAX_SIZE : sizeof(Denominator));
    }

    char * serializeToMemory(ConstAggregateDataPtr __restrict place, char * dst, std::optional<size_t> /* version */) const final
    {
        writeBinaryLittleEndian(this->data(place).numerator, dst);

        if constexpr (std::is_unsigned_v<Denominator>)
            dst = writeVarUInt(this->data(place).denominator, dst);
        else
            writeBinary(this->data(place).denominator, dst);

        return dst;
    }

    void deserialize(AggregateDataPtr __restrict place, ReadBuffer & buf, std::optional<size_t> /* version */, Arena *) const override
    {
        readBinaryLittleEndian(this->data(place).numerator, buf);

        if constexpr (std::is_unsigned_v<Denominator>)
            readVarUInt(this->data(place).denominator, buf);
        else /// Floating point denominator type can be used
            readBinary(this->data(place).denominator, buf);
    }

    void insertResultInto(AggregateDataPtr __restrict place, IColumn & to, Arena *) const override
    {
        const auto compute_avg = [&]() -> Float64
        {
            if constexpr (is_decimal<Numerator> || is_decimal<Denominator>)
                return this->data(place).divideIfAnyDecimal(num_scale, denom_scale);
            else
                return this->data(place).divide();
        };

        const auto & res_type = this->getResultType();
        WhichDataType result_which(res_type);

        /// Processing of results with Date/Time types. The Float64 average is computed only on
        /// the paths that consume it: the exact integer paths run once per aggregation key and
        /// must not pay for an unused Float64 division.
        if (callOnBasicType<void, false, false, false, true>(result_which.idx, [&](auto types) -> bool
        {
            using ValueType = typename decltype(types)::RightType;
            auto & col = assert_cast<ColumnVectorOrDecimal<ValueType> &>(to);
            /// Integer-backed result types need the division done exactly in integer space
            /// whenever the accumulated numerator is exact: Float64 loses precision above 2^53
            /// and its rounding artifacts are visible in wide types (nanosecond DateTime64).
            if constexpr (is_decimal<ValueType>)
            {
                if constexpr (is_decimal<Numerator> && std::is_integral_v<Denominator>)
                {
                    /// For avg over DateTime64/Time64 the numerator scale matches the result scale,
                    /// so the quotient of the raw values is directly the result's native value.
                    if (num_scale == col.getScale())
                    {
                        col.getData().push_back(avgResultToValueExact<ValueType>(this->data(place).numerator, this->data(place).denominator));
                        return true;
                    }
                }
                col.getData().push_back(avgResultToValue<ValueType>(compute_avg(), col.getScale()));
            }
            else
            {
                if constexpr (std::is_integral_v<Numerator> && std::is_integral_v<Denominator>)
                    col.getData().push_back(avgResultToValueExact<ValueType>(this->data(place).numerator, this->data(place).denominator));
                else
                    col.getData().push_back(avgResultToValue<ValueType>(compute_avg()));
            }
            return true;
        }))
            return;

        /// `Interval` is backed by `Int64` and is not one of the basic types dispatched above.
        /// The average of a set of intervals is an interval of the same unit, so the result keeps
        /// the type of the argument and only the number of units is averaged.
        if (result_which.isInterval())
        {
            auto & col = assert_cast<ColumnVector<Int64> &>(to);
            if constexpr (std::is_integral_v<Numerator> && std::is_integral_v<Denominator>)
                col.getData().push_back(avgResultToValueExact<Int64>(this->data(place).numerator, this->data(place).denominator));
            else
                col.getData().push_back(avgResultToValue<Int64>(compute_avg()));
            return;
        }

        assert_cast<ColumnVector<Float64> &>(to).getData().push_back(compute_avg());
    }


#if USE_EMBEDDED_COMPILER

    [[nodiscard]] bool isCompilable() const override
    {
        if constexpr (!canBeNativeType<Numerator>() || !canBeNativeType<Denominator>())
            return false;

        bool can_be_compiled = true;

        for (const auto & argument : this->argument_types)
            can_be_compiled &= canBeNativeType(*argument);

        const auto & result_type = this->getResultType();
        can_be_compiled &= canBeNativeType(*result_type);

        /// JIT compilation does not support non-float result types (like DateTime[64]/Time[64])
        can_be_compiled &= WhichDataType(result_type).isFloat64();

        return can_be_compiled;
    }

    void compileCreate(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr) const override
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);
        b.CreateMemSet(aggregate_data_ptr, llvm::ConstantInt::get(b.getInt8Ty(), 0), sizeof(Fraction), llvm::assumeAligned(this->alignOfData()));
    }

    void compileMergeImpl(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr) const
    requires(canBeNativeType<Numerator>() && canBeNativeType<Denominator>())
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        auto * numerator_type = toNativeType<Numerator>(b);

        auto * numerator_dst_ptr = aggregate_data_dst_ptr;
        auto * numerator_dst_value = b.CreateLoad(numerator_type, numerator_dst_ptr);
        numerator_dst_value->setAlignment(llvm::Align(alignof(TNumerator)));

        auto * numerator_src_ptr = aggregate_data_src_ptr;
        auto * numerator_src_value = b.CreateLoad(numerator_type, numerator_src_ptr);
        numerator_src_value->setAlignment(llvm::Align(alignof(TNumerator)));

        auto * numerator_result_value = numerator_type->isIntegerTy() ? b.CreateAdd(numerator_dst_value, numerator_src_value) : b.CreateFAdd(numerator_dst_value, numerator_src_value);
        b.CreateStore(numerator_result_value, numerator_dst_ptr)->setAlignment(llvm::Align(alignof(TNumerator)));

        auto * denominator_type = toNativeType<Denominator>(b);
        static constexpr size_t denominator_offset = offsetof(Fraction, denominator);
        auto * denominator_dst_ptr = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), aggregate_data_dst_ptr, denominator_offset);
        auto * denominator_src_ptr = b.CreateConstInBoundsGEP1_64(b.getInt8Ty(), aggregate_data_src_ptr, denominator_offset);

        auto * denominator_dst_value = b.CreateLoad(denominator_type, denominator_dst_ptr);
        denominator_dst_value->setAlignment(llvm::Align(alignof(TDenominator)));
        auto * denominator_src_value = b.CreateLoad(denominator_type, denominator_src_ptr);
        denominator_src_value->setAlignment(llvm::Align(alignof(TDenominator)));

        auto * denominator_result_value = denominator_type->isIntegerTy() ? b.CreateAdd(denominator_src_value, denominator_dst_value) : b.CreateFAdd(denominator_src_value, denominator_dst_value);
        b.CreateStore(denominator_result_value, denominator_dst_ptr)->setAlignment(llvm::Align(alignof(TDenominator)));
    }

    void
    compileMerge(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_dst_ptr, llvm::Value * aggregate_data_src_ptr) const override
    {
        if constexpr (canBeNativeType<Numerator>() && canBeNativeType<Denominator>())
            compileMergeImpl(builder, aggregate_data_dst_ptr, aggregate_data_src_ptr);
    }

    llvm::Value * compileGetResultImpl(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr) const
    requires(canBeNativeType<Numerator>() && canBeNativeType<Denominator>())
    {
        const auto & result_type = this->getResultType();
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        auto * numerator_type = toNativeType<Numerator>(b);
        auto * numerator_ptr = aggregate_data_ptr;
        auto * numerator_value = b.CreateLoad(numerator_type, numerator_ptr);
        numerator_value->setAlignment(llvm::Align(alignof(TNumerator)));

        auto * denominator_type = toNativeType<Denominator>(b);
        static constexpr size_t denominator_offset = offsetof(Fraction, denominator);
        auto * denominator_ptr = b.CreateConstGEP1_32(b.getInt8Ty(), aggregate_data_ptr, denominator_offset);
        auto * denominator_value = b.CreateLoad(denominator_type, denominator_ptr);
        denominator_value->setAlignment(llvm::Align(alignof(TDenominator)));

        auto * double_numerator = nativeCast<Numerator>(b, numerator_value, result_type);
        auto * double_denominator = nativeCast<Denominator>(b, denominator_value, result_type);

        /// If numerator is decimal, we need to scale it to the result type
        if constexpr (is_decimal<Numerator>)
        {
            auto scale = getDecimalScale(*removeNullable(this->argument_types[0]));
            auto multiplier = DecimalUtils::scaleMultiplier<NativeType<Numerator>>(scale);

            llvm::Value * multiplier_value = nullptr;
            if constexpr (!is_over_big_decimal<Numerator>)
            {
                multiplier_value = llvm::ConstantInt::get(numerator_type, static_cast<uint64_t>(multiplier), true);
            }
            else
            {
                llvm::APInt value(numerator_type->getIntegerBitWidth(), multiplier.items);
                multiplier_value = llvm::ConstantInt::get(numerator_type, value);
            }

            auto double_multiplier = nativeCast<Numerator>(b, multiplier_value, result_type);
            double_numerator = b.CreateFDiv(double_numerator, double_multiplier);
        }

        return b.CreateFDiv(double_numerator, double_denominator);
    }

    llvm::Value * compileGetResult(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr) const override
    {
        if constexpr (canBeNativeType<Numerator>() && canBeNativeType<Denominator>())
            return compileGetResultImpl(builder, aggregate_data_ptr);
        return nullptr;
    }

#endif

private:
    UInt32 num_scale;
    UInt32 denom_scale;
};

template <typename T>
using AvgFieldType = std::conditional_t<is_decimal<T>,
    std::conditional_t<
        std::is_same_v<T, Decimal512>, Decimal512,
        std::conditional_t<std::is_same_v<T, Decimal256>, Decimal256, Decimal128>>,
    NearestFieldType<T>>;

/// It has `addBatchLookupTable8`, unlike the other descendants of `AggregateFunctionAvgBase`.
template <typename T>
class AggregateFunctionAvg
    : public IAggregateFunctionDataHelperWithLookupTable8<
        AvgFraction<AvgFieldType<T>, UInt64>,
        AggregateFunctionAvg<T>,
        AggregateFunctionAvgBase<AvgFieldType<T>, UInt64, AggregateFunctionAvg<T>>>
{
public:
    using Base = AggregateFunctionAvgBase<AvgFieldType<T>, UInt64, AggregateFunctionAvg<T>>;
    using WithLookupTable8 = IAggregateFunctionDataHelperWithLookupTable8<AvgFraction<AvgFieldType<T>, UInt64>, AggregateFunctionAvg<T>, Base>;
    using WithLookupTable8::WithLookupTable8;

    using Numerator = typename Base::Numerator;
    using Denominator = typename Base::Denominator;
    using Fraction = typename Base::Fraction;
    using ColVecType = ColumnVectorOrDecimal<T>;

    /// `avg` of Decimal32 and Decimal64 adds the non-negative values before the first negative one in a batch with `addNonNegativeToDecimal128Total`.
    static constexpr bool add_non_negative_rows_narrow = std::is_same_v<T, Decimal32> || std::is_same_v<T, Decimal64>;

    void add(AggregateDataPtr __restrict place, const IColumn ** columns, size_t row_num, Arena *) const final
    {
        increment(place, Numerator(static_cast<const ColVecType &>(*columns[0]).getData()[row_num]));
        ++this->data(place).denominator;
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
            row_begin = addDecimalsUntilNegative<false, T>(row_begin, row_end, places, place_offset, columns, if_argument_pos, addNonNegativeRow);
            /// Not inlined, see `addDecimalsUntilNegative`.
            if (row_begin != row_end)
                [[clang::noinline]] WithLookupTable8::addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
        }
        else
            WithLookupTable8::addBatch(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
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
            row_begin = addDecimalsUntilNegative<true, T>(row_begin, row_end, places, place_offset, columns, if_argument_pos, addNonNegativeRow);
            /// Not inlined, see `addDecimalsUntilNegative`.
            if (row_begin != row_end)
                [[clang::noinline]] WithLookupTable8::addBatchWithNonNullPlaces(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
        }
        else
            WithLookupTable8::addBatchWithNonNullPlaces(row_begin, row_end, places, place_offset, columns, arena, if_argument_pos);
    }

    void addManyDefaults(
        AggregateDataPtr __restrict place,
        const IColumn ** /*columns*/,
        size_t length,
        Arena * /*arena*/) const override
    {
        this->data(place).denominator += length;
    }

    void addBatchSinglePlace(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        Arena *,
        ssize_t if_argument_pos) const final
    {
        AggregateFunctionSumData<Numerator> sum_data;
        const auto & column = assert_cast<const ColVecType &>(*columns[0]);
        if (if_argument_pos >= 0)
        {
            const auto & flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData();
            sum_data.addManyConditional(column.getData().data(), flags.data(), row_begin, row_end);
            this->data(place).denominator += countBytesInFilter(flags.data(), row_begin, row_end);
        }
        else
        {
            sum_data.addMany(column.getData().data(), row_begin, row_end);
            this->data(place).denominator += (row_end - row_begin);
        }
        increment(place, sum_data.get());
    }

    void addBatchSinglePlaceNotNull(
        size_t row_begin,
        size_t row_end,
        AggregateDataPtr __restrict place,
        const IColumn ** columns,
        const UInt8 * null_map,
        Arena *,
        ssize_t if_argument_pos)
        const final
    {
        AggregateFunctionSumData<Numerator> sum_data;
        const auto & column = assert_cast<const ColVecType &>(*columns[0]);
        if (if_argument_pos >= 0)
        {
            /// Merge the 2 sets of flags (null and if) into a single one. This allows us to use parallelizable sums when available
            const auto * if_flags = assert_cast<const ColumnUInt8 &>(*columns[if_argument_pos]).getData().data();
            const size_t span = row_end - row_begin;
            auto final_flags = std::make_unique_for_overwrite<UInt8[]>(span);
            size_t used_value = 0;
            for (size_t i = row_begin; i < row_end; ++i)
            {
                UInt8 kept = (!null_map[i]) & !!if_flags[i];
                final_flags[i - row_begin] = kept;
                used_value += kept;
            }

            sum_data.addManyConditional(column.getData().data() + row_begin, final_flags.get(), 0, span);
            this->data(place).denominator += used_value;
        }
        else
        {
            sum_data.addManyNotNull(column.getData().data(), null_map, row_begin, row_end);
            this->data(place).denominator += (row_end - row_begin) - countBytesInFilter(null_map, row_begin, row_end);
        }
        increment(place, sum_data.get());
    }

    void setSumAndCount(AggregateDataPtr __restrict place, const Field & sum, UInt64 count) const override
    {
        if constexpr (is_decimal<Numerator>)
            increment(place, sum.safeGet<DecimalField<Numerator>>().getValue());
        else
            increment(place, sum.safeGet<Numerator>());
        this->data(place).denominator += count;
    }

    [[nodiscard]] String getName() const override { return "avg"; }

#if USE_EMBEDDED_COMPILER

    void compileAddImpl(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, const ValuesWithType & arguments, bool non_negative_argument) const
    requires(canBeNativeType<Numerator>() && canBeNativeType<Denominator>())
    {
        llvm::IRBuilder<> & b = static_cast<llvm::IRBuilder<> &>(builder);

        if (add_non_negative_rows_narrow && non_negative_argument)
        {
            compileAddNonNegativeToDecimal128Total(b, aggregate_data_ptr, arguments[0].value);
        }
        else
        {
            auto * numerator_type = toNativeType<Numerator>(b);

            auto * numerator_ptr = aggregate_data_ptr;
            auto * numerator_value = b.CreateLoad(numerator_type, numerator_ptr);
            numerator_value->setAlignment(llvm::Align(alignof(Numerator)));
            auto * value_cast_to_numerator = nativeCast(b, arguments[0], toNativeDataType<Numerator>());
            auto * numerator_result_value = numerator_type->isIntegerTy() ? b.CreateAdd(numerator_value, value_cast_to_numerator) : b.CreateFAdd(numerator_value, value_cast_to_numerator);
            b.CreateStore(numerator_result_value, numerator_ptr)->setAlignment(llvm::Align(alignof(Numerator)));
        }

        auto * denominator_type = toNativeType<Denominator>(b);
        static constexpr size_t denominator_offset = offsetof(Fraction, denominator);
        auto * denominator_ptr = b.CreateConstGEP1_32(b.getInt8Ty(), aggregate_data_ptr, denominator_offset);
        auto * denominator_value_loaded = b.CreateLoad(denominator_type, denominator_ptr);
        denominator_value_loaded->setAlignment(llvm::Align(alignof(Denominator)));
        auto * denominator_value_updated = b.CreateAdd(denominator_value_loaded, llvm::ConstantInt::get(denominator_type, 1));
        b.CreateStore(denominator_value_updated, denominator_ptr)->setAlignment(llvm::Align(alignof(Denominator)));
    }

    void compileAdd(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, const ValuesWithType & arguments) const override
    {
        if constexpr (canBeNativeType<Numerator>() && canBeNativeType<Denominator>())
            compileAddImpl(builder, aggregate_data_ptr, arguments, false);
    }

    [[nodiscard]] bool hasCompileAddNonNegative() const override { return add_non_negative_rows_narrow; }

    void compileAddNonNegative(llvm::IRBuilderBase & builder, llvm::Value * aggregate_data_ptr, const ValuesWithType & arguments) const override
    {
        if constexpr (canBeNativeType<Numerator>() && canBeNativeType<Denominator>())
            compileAddImpl(builder, aggregate_data_ptr, arguments, true);
    }

#endif

private:
    static void NO_SANITIZE_UNDEFINED increment(AggregateDataPtr __restrict place, Numerator inc)
    {
        AggregateFunctionAvg::data(place).numerator += inc;
    }

    static ALWAYS_INLINE void addNonNegativeRow(AggregateDataPtr __restrict place, UInt64 value)
    {
        addNonNegativeToDecimal128Total(AggregateFunctionAvg::data(place).numerator.value, value);
        ++AggregateFunctionAvg::data(place).denominator;
    }
};
}
