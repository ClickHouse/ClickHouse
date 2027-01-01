#pragma once

#include <type_traits>
#include <Core/AccurateComparison.h>

#include <DataTypes/DataTypesDecimal.h>
#include <Columns/ColumnsNumber.h>
#include <Functions/IFunction.h>
#include <Functions/FunctionHelpers.h>
#include <Functions/castTypeToEither.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/castColumn.h>
#include <Common/VectorWithMemoryTracking.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int DECIMAL_OVERFLOW;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}


struct DecimalOpHelpers
{
    /* These functions perform main arithmetic logic.
     * The integer type `Wide` is the native type of the result: `Int256`, or `Int512` when an argument is `Decimal512`.
     * As soon as intermediate results may not fit Decimal256 (e.g. 1e36, scale 10),
     * we may not operate with Decimals. Later on this big number may be shrunk (e.g. result scale is 0 in the case above).
     * That's why we need to store intermediate results in a flexible extendable storage (here we use std::vector)
     * Here we operate on numbers using simple digit arithmetic.
     * This is the reason these functions are slower than traditional ones.
     *
     * Here and below we use UInt8 for storing digits (0-9 range with maximum carry of 9 will definitely fit this)
     */
    static VectorWithMemoryTracking<UInt8> multiply(const VectorWithMemoryTracking<UInt8> & num1, const VectorWithMemoryTracking<UInt8> & num2)
    {
        const auto len1 = static_cast<UInt16>(num1.size());
        const auto len2 = static_cast<UInt16>(num2.size());
        if (len1 == 0 || len2 == 0)
            return {0};

        VectorWithMemoryTracking<UInt8> result(len1 + len2, 0);
        UInt16 i_n1 = 0;
        UInt16 i_n2 = 0;

        for (Int32 i = len1 - 1; i >= 0; --i)
        {
            UInt16 carry = 0;
            i_n2 = 0;
            for (Int32 j = len2 - 1; j >= 0; --j)
            {
                if (unlikely(i_n1 + i_n2 >= len1 + len2))
                    throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow: result bigger that Decimal256");
                UInt16 sum = num1[i] * num2[j] + result[i_n1 + i_n2] + carry;
                carry = sum / 10;
                result[i_n1 + i_n2] = sum % 10;
                ++i_n2;
            }

            if (carry > 0)
            {
                if (unlikely(i_n1 + i_n2 >= len1 + len2))
                    throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow: result bigger that Decimal256");
                result[i_n1 + i_n2] += carry;
            }

            ++i_n1;
        }

        // Maximum Int32 value exceeds 2 billion, we can safely use it for array length storing
        Int32 i = static_cast<Int32>(result.size() - 1);

        while (i >= 0 && result[i] == 0)
        {
            result.pop_back();
            --i;
        }
        if (i == -1)
            return {0};

        std::reverse(result.begin(), result.end());
        return result;
    }

    /// The absolute value of `x` in the unsigned type of the width of `Wide`. The arithmetic below is on absolute
    /// values, and the absolute value of the minimum of `Wide` does not fit into `Wide` itself.
    template <typename Wide, typename T>
    static make_unsigned_t<Wide> magnitude(const T & x)
    {
        using Unsigned = make_unsigned_t<Wide>;
        const Unsigned extended = static_cast<Unsigned>(static_cast<Wide>(x));
        return x < 0 ? Unsigned(0) - extended : extended;
    }

    /// The decimal digits of the absolute value of `x`, the most significant one first.
    /// The digits are taken off in the signed type: its division is the fast one, the division of the unsigned type
    /// is not inlined. Only the absolute value of the minimum does not fit there, and its last digit is taken off first.
    template <typename Wide, typename T>
    static VectorWithMemoryTracking<UInt8> digitsOfMagnitude(const T & x)
    {
        const auto absolute = magnitude<Wide>(x);
        const Wide absolute_signed = static_cast<Wide>(absolute);
        if (absolute_signed >= 0)
            return toDigits<Wide>(absolute_signed);

        VectorWithMemoryTracking<UInt8> result = toDigits<Wide>(static_cast<Wide>(absolute / 10));
        result.push_back(static_cast<UInt8>(absolute % 10));
        return result;
    }

    /// The digits of the quotient of `number` and `divisor`, without leading zeros. The divisor is not zero,
    /// and it is the absolute value of a signed number of the type `Wide` (see `magnitude`).
    /// It is long division, a digit of the number at a time: the remainder is multiplied by ten, the next digit is added,
    /// and the result is divided by the divisor. The remainder is below the divisor, so nothing overflows as long as
    /// ten times the divisor fits into `Wide`, and this is the usual and the fast way. A larger divisor, one of almost
    /// the maximum number of digits, takes the way without the multiplication (`divideByLargeDivisor`):
    /// it used to overflow and to give a wrong quotient.
    template <typename Wide>
    static VectorWithMemoryTracking<UInt8> divide(const VectorWithMemoryTracking<UInt8> & number, const make_unsigned_t<Wide> & unsigned_divisor)
    {
        using Unsigned = make_unsigned_t<Wide>;
        static const Unsigned max_divisor_to_multiply = static_cast<Unsigned>(std::numeric_limits<Wide>::max() / 10);
        if (unsigned_divisor > max_divisor_to_multiply)
            return divideByLargeDivisor<Unsigned>(number, unsigned_divisor);

        /// The division of the signed type is the fast one: see `digitsOfMagnitude`.
        const Wide divisor = static_cast<Wide>(unsigned_divisor);

        VectorWithMemoryTracking<UInt8> result;
        const auto max_index = number.size() - 1;

        UInt16 idx = 0;
        Wide temp = 0;

        while (temp < divisor && max_index >= idx)
        {
            temp = temp * 10 + number[idx];
            ++idx;
        }

        if (unlikely(temp == 0))
            return {0};

        while (max_index >= idx)
        {
            result.push_back(static_cast<UInt8>(temp / divisor));
            temp = (temp % divisor) * 10 + number[idx];
            ++idx;
        }
        result.push_back(static_cast<UInt8>(temp / divisor));

        return result;
    }

    /// The same as `divide`, for a divisor so large that ten times the remainder does not fit into the type.
    /// The multiplication is replaced with ten additions of the remainder, and the divisor is subtracted whenever
    /// the sum reaches it. The sum stays below twice the divisor (below the divisor plus ten when the digit is added),
    /// which fits into the unsigned type.
    template <typename Unsigned>
    static VectorWithMemoryTracking<UInt8> divideByLargeDivisor(const VectorWithMemoryTracking<UInt8> & number, const Unsigned & divisor)
    {
        VectorWithMemoryTracking<UInt8> result;
        Unsigned remainder = 0;
        for (const UInt8 digit : number)
        {
            Unsigned sum = 0;
            UInt8 quotient_digit = 0;
            for (size_t i = 0; i < 10; ++i)
            {
                sum += remainder;
                if (sum >= divisor)
                {
                    sum -= divisor;
                    ++quotient_digit;
                }
            }

            sum += digit;
            while (sum >= divisor)
            {
                sum -= divisor;
                ++quotient_digit;
            }

            remainder = sum;
            if (quotient_digit != 0 || !result.empty())
                result.push_back(quotient_digit);
        }

        if (result.empty())
            return {0};

        return result;
    }

    template <typename Wide>
    static VectorWithMemoryTracking<UInt8> toDigits(Wide x)
    {
        VectorWithMemoryTracking<UInt8> result;
        if (x >= 10)
            result = toDigits<Wide>(x / 10);

        result.push_back(static_cast<UInt8>(x % 10));
        return result;
    }

    template <typename Wide>
    static Wide fromDigits(const VectorWithMemoryTracking<UInt8> & digits)
    {
        Wide result = 0;
        UInt32 scale = 0;
        for (auto i = digits.rbegin(); i != digits.rend(); ++i)
        {
            result += DecimalUtils::scaleMultiplier<Wide>(scale) * (*i);
            ++scale;
        }
        return result;
    }
};


template <typename ResultType, typename Transform>
struct Processor
{
    const Transform transform;

    explicit Processor(Transform transform_)
        : transform(std::move(transform_))
    {}

    template <typename FirstArgVectorType, typename SecondArgType>
    void NO_INLINE
    vectorConstant(const FirstArgVectorType & vec_first, const SecondArgType second_value,
                   PaddedPODArray<typename ResultType::FieldType> & vec_to, UInt16 scale_a, UInt16 scale_b, UInt16 result_scale,
                   size_t input_rows_count) const
    {
        vec_to.resize(input_rows_count);

        for (size_t i = 0; i < input_rows_count; ++i)
            vec_to[i] = transform.template execute<typename ResultType::FieldType>(vec_first[i], second_value, scale_a, scale_b, result_scale);
    }

    template <typename FirstArgVectorType, typename SecondArgVectorType>
    void NO_INLINE
    vectorVector(const FirstArgVectorType & vec_first, const SecondArgVectorType & vec_second,
                 PaddedPODArray<typename ResultType::FieldType> & vec_to, UInt16 scale_a, UInt16 scale_b, UInt16 result_scale,
                 size_t input_rows_count) const
    {
        vec_to.resize(input_rows_count);

        for (size_t i = 0; i < input_rows_count; ++i)
            vec_to[i] = transform.template execute<typename ResultType::FieldType>(vec_first[i], vec_second[i], scale_a, scale_b, result_scale);
    }

    template <typename FirstArgType, typename SecondArgVectorType>
    void NO_INLINE
    constantVector(const FirstArgType & first_value, const SecondArgVectorType & vec_second,
                   PaddedPODArray<typename ResultType::FieldType> & vec_to, UInt16 scale_a, UInt16 scale_b, UInt16 result_scale,
                   size_t input_rows_count) const
    {
        vec_to.resize(input_rows_count);

        for (size_t i = 0; i < input_rows_count; ++i)
            vec_to[i] = transform.template execute<typename ResultType::FieldType>(first_value, vec_second[i], scale_a, scale_b, result_scale);
    }
};


template <typename FirstArgType, typename SecondArgType, typename ResultType, typename Transform>
struct DecimalArithmeticsImpl
{
    static ColumnPtr execute(Transform transform, const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count)
    {
        using FirstArgValueType = typename FirstArgType::FieldType;
        using FirstArgColumnType = typename FirstArgType::ColumnType;
        using SecondArgValueType = typename SecondArgType::FieldType;
        using SecondArgColumnType = typename SecondArgType::ColumnType;
        using ResultColumnType = typename ResultType::ColumnType;

        auto scale_a = static_cast<UInt16>(getDecimalScale(*arguments[0].type));
        auto scale_b = static_cast<UInt16>(getDecimalScale(*arguments[1].type));
        auto result_scale = static_cast<UInt16>(getDecimalScale(*result_type->getPtr()));

        auto op = Processor<ResultType, Transform>{std::move(transform)};

        auto result_col = result_type->createColumn();
        auto col_to = assert_cast<ResultColumnType *>(result_col.get());

        const auto * first_col = checkAndGetColumn<FirstArgColumnType>(arguments[0].column.get());
        const auto * second_col = checkAndGetColumn<SecondArgColumnType>(arguments[1].column.get());
        const auto * first_col_const = typeid_cast<const ColumnConst *>(arguments[0].column.get());
        const auto * second_col_const = typeid_cast<const ColumnConst *>(arguments[1].column.get());

        if (first_col)
        {
            if (second_col_const)
                op.vectorConstant(first_col->getData(), second_col_const->template getValue<SecondArgValueType>(), col_to->getData(), scale_a, scale_b, result_scale, input_rows_count);
            else
                op.vectorVector(first_col->getData(), second_col->getData(), col_to->getData(), scale_a, scale_b, result_scale, input_rows_count);
        }
        else if (first_col_const)
        {
            op.constantVector(first_col_const->template getValue<FirstArgValueType>(), second_col->getData(), col_to->getData(), scale_a, scale_b, result_scale, input_rows_count);
        }
        else
        {
            throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column {} of first argument of function {}",
                            arguments[0].column->getName(), Transform::name);
        }

        return result_col;
    }
};


template <typename Transform>
class FunctionsDecimalArithmetics final : public IFunction
{
public:
    static constexpr auto name = Transform::name;
    static FunctionPtr create(ContextPtr) { return std::make_shared<FunctionsDecimalArithmetics>(); }

    [[nodiscard]] String getName() const override
    {
        return name;
    }

    [[nodiscard]] bool isVariadic() const override { return true; }
    [[nodiscard]] size_t getNumberOfArguments() const override { return 0; }
    [[nodiscard]] bool isSuitableForShortCircuitArgumentsExecution(const DataTypesWithConstInfo & /*arguments*/) const override { return Transform::suitable_for_short_circuit; }
    [[nodiscard]] bool canBeExecutedOnDefaultArguments() const override { return Transform::valid_on_default_arguments; }
    /// `divideDecimal` throws on a zero divisor, `multiplyDecimal` on overflow.
    [[nodiscard]] std::optional<bool> canThrowIfKnown(const DataTypesWithConstInfo & /*arguments*/) const override { return true; }

    /// Documentation-only — arithmetic on two `Decimal` operands; the optional
    /// third argument is a const-`UInt8` scale for the result. The output is
    /// a `Decimal256` with that scale, or a `Decimal512` when an argument is a `Decimal512`;
    /// the legacy `getReturnTypeImpl` below stays authoritative.
    [[nodiscard]] String getSignatureString() const override
    {
        return "(Decimal, Decimal, [const UInt8]) -> Decimal256";
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const ColumnsWithTypeAndName & arguments) const override
    {
        if (arguments.size() != 2 && arguments.size() != 3)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Number of arguments for function {} does not match: 2 or 3 expected", getName());

        if (!isDecimal(arguments[0].type) || !isDecimal(arguments[1].type))
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Arguments for {} function must be Decimal", getName());

        auto scale
            = static_cast<UInt8>(std::max(getDecimalScale(*arguments[0].type->getPtr()), getDecimalScale(*arguments[1].type->getPtr())));

        /// The result is a `Decimal256`, as it was before `Decimal512` existed, unless an argument is a `Decimal512`.
        const bool is_512_bit = WhichDataType(arguments[0].type).isDecimal512() || WhichDataType(arguments[1].type).isDecimal512();
        const size_t max_scale = is_512_bit ? DecimalUtils::max_precision<Decimal512> : DecimalUtils::max_precision<Decimal256>;

        if (arguments.size() == 3)
        {
            WhichDataType which_scale(arguments[2].type.get());

            if (!which_scale.isUInt8())
                throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal type {} of third argument of function {}. "
                    "Should be constant UInt8 from range[0, {}]", arguments[2].type->getName(), getName(), max_scale);

            const ColumnConst * scale_column = checkAndGetColumnConst<ColumnUInt8>(arguments[2].column.get());

            if (!scale_column)
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Illegal column of third argument of function {}. "
                    "Should be constant UInt8", getName());

            scale = scale_column->getValue<UInt8>();
        }

        /**
        At compile time, result is unknown. We only know the Scale (number of fractional digits) at runtime.
        Also nothing is known about size of whole part.
        As in simple division/multiplication for decimals, we scale the result up, but it is explicit here and no downscale is performed.
        It guarantees that result will have given scale and it can also be MANUALLY converted to other decimal types later.
        **/
        if (scale > max_scale)
            throw Exception(ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT, "Illegal value of third argument of function {}: "
                            "must be integer in range [0, {}]", this->getName(), max_scale);

        if (is_512_bit)
            return make_intrusive<DataTypeDecimal512>(static_cast<UInt32>(DecimalUtils::max_precision<Decimal512>), scale);
        return make_intrusive<DataTypeDecimal256>(static_cast<UInt32>(DecimalUtils::max_precision<Decimal256>), scale);
    }

    [[nodiscard]] DataTypePtr getReturnTypeImpl(const DataTypes & arguments) const override
    {
        ColumnsWithTypeAndName columns;
        columns.reserve(arguments.size());
        for (const auto & type : arguments)
            columns.emplace_back(nullptr, type, String{});

        return getReturnTypeImpl(columns);
    }

    [[nodiscard]] bool useDefaultImplementationForConstants() const override { return true; }
    [[nodiscard]] ColumnNumbers getArgumentsThatAreAlwaysConstant() const override { return {2}; }

    [[nodiscard]] ColumnPtr executeImpl(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const override
    {
        return resolveOverload(arguments, result_type, input_rows_count);
    }

private:
    // long resolver to call proper templated func
    [[nodiscard]] ColumnPtr resolveOverload(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type, size_t input_rows_count) const
    {
        WhichDataType which_dividend(arguments[0].type.get());
        WhichDataType which_divisor(arguments[1].type.get());

        if (which_dividend.isDecimal512() || which_divisor.isDecimal512())
        {
            /// One kernel serves every pair with a `Decimal512`: the other argument is widened first,
            /// which keeps its scale and its value.
            auto widen = [](const ColumnWithTypeAndName & argument)
            {
                auto wide_type = make_intrusive<DataTypeDecimal512>(static_cast<UInt32>(DecimalUtils::max_precision<Decimal512>), getDecimalScale(*argument.type));
                return ColumnWithTypeAndName{castColumn(argument, wide_type), wide_type, argument.name};
            };

            ColumnsWithTypeAndName widened_arguments{widen(arguments[0]), widen(arguments[1])};
            return DecimalArithmeticsImpl<DataTypeDecimal512, DataTypeDecimal512, DataTypeDecimal512, Transform>::execute(
                Transform{}, widened_arguments, result_type, input_rows_count);
        }

        if (which_dividend.isDecimal32())
        {
            using DividendType = DataTypeDecimal32;
            if (which_divisor.isDecimal32())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal32, DataTypeDecimal256, Transform>::execute(Transform{}, arguments, result_type, input_rows_count);
            if (which_divisor.isDecimal64())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal64, DataTypeDecimal256, Transform>::execute(
                    Transform{}, arguments, result_type, input_rows_count);
            if (which_divisor.isDecimal128())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal128, DataTypeDecimal256, Transform>::execute(
                    Transform{}, arguments, result_type, input_rows_count);
            if (which_divisor.isDecimal256())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal256, DataTypeDecimal256, Transform>::execute(
                    Transform{}, arguments, result_type, input_rows_count);
        }

        else if (which_dividend.isDecimal64())
        {
            using DividendType = DataTypeDecimal64;
            if (which_divisor.isDecimal32())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal32, DataTypeDecimal256, Transform>::execute(Transform{}, arguments, result_type, input_rows_count);
            if (which_divisor.isDecimal64())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal64, DataTypeDecimal256, Transform>::execute(
                    Transform{}, arguments, result_type, input_rows_count);
            if (which_divisor.isDecimal128())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal128, DataTypeDecimal256, Transform>::execute(
                    Transform{}, arguments, result_type, input_rows_count);
            if (which_divisor.isDecimal256())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal256, DataTypeDecimal256, Transform>::execute(
                    Transform{}, arguments, result_type, input_rows_count);
        }

        else if (which_dividend.isDecimal128())
        {
            using DividendType = DataTypeDecimal128;
            if (which_divisor.isDecimal32())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal32, DataTypeDecimal256, Transform>::execute(Transform{}, arguments, result_type, input_rows_count);
            if (which_divisor.isDecimal64())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal64, DataTypeDecimal256, Transform>::execute(
                    Transform{}, arguments, result_type, input_rows_count);
            if (which_divisor.isDecimal128())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal128, DataTypeDecimal256, Transform>::execute(
                    Transform{}, arguments, result_type, input_rows_count);
            if (which_divisor.isDecimal256())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal256, DataTypeDecimal256, Transform>::execute(
                    Transform{}, arguments, result_type, input_rows_count);
        }

        else if (which_dividend.isDecimal256())
        {
            using DividendType = DataTypeDecimal256;
            if (which_divisor.isDecimal32())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal32, DataTypeDecimal256, Transform>::execute(Transform{}, arguments, result_type, input_rows_count);
            if (which_divisor.isDecimal64())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal64, DataTypeDecimal256, Transform>::execute(
                    Transform{}, arguments, result_type, input_rows_count);
            if (which_divisor.isDecimal128())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal128, DataTypeDecimal256, Transform>::execute(
                    Transform{}, arguments, result_type, input_rows_count);
            if (which_divisor.isDecimal256())
                return DecimalArithmeticsImpl<DividendType, DataTypeDecimal256, DataTypeDecimal256, Transform>::execute(
                    Transform{}, arguments, result_type, input_rows_count);
        }

        // the compiler is happy now
        return nullptr;
    }
};

}
