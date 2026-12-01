#include <Functions/FunctionsDecimalArithmetics.h>
#include <Functions/FunctionFactory.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int DECIMAL_OVERFLOW;
    extern const int ILLEGAL_DIVISION;
}

namespace
{

struct DivideDecimalsImpl
{
    static constexpr auto name = "divideDecimal";
    static constexpr auto suitable_for_short_circuit = true;
    static constexpr bool valid_on_default_arguments = false;

    /// `ResultDecimal` is `Decimal256`, or `Decimal512` when an argument is a `Decimal512`.
    template <typename ResultDecimal, typename FirstType, typename SecondType>
    static ResultDecimal
    execute(FirstType a, SecondType b, UInt16 scale_a, UInt16 scale_b, UInt16 result_scale)
    {
        using Wide = typename ResultDecimal::NativeType;

        if (b.value == 0)
            throw DB::Exception(ErrorCodes::ILLEGAL_DIVISION, "Division by zero");
        if (a.value == 0)
            return ResultDecimal(0);

        using UnsignedWide = make_unsigned_t<Wide>;

        Wide sign_a = a.value < 0 ? -1 : 1;
        Wide sign_b = b.value < 0 ? -1 : 1;

        VectorWithMemoryTracking<UInt8> a_digits = DecimalOpHelpers::toDigits<UnsignedWide>(DecimalOpHelpers::magnitude<Wide>(a.value));

        while (scale_a < scale_b + result_scale)
        {
            a_digits.push_back(0);
            ++scale_a;
        }

        while (scale_a > scale_b + result_scale && !a_digits.empty())
        {
            a_digits.pop_back();
            --scale_a;
        }

        if (a_digits.empty())
            return ResultDecimal(0);

        VectorWithMemoryTracking<UInt8> divided = DecimalOpHelpers::divide<UnsignedWide>(a_digits, DecimalOpHelpers::magnitude<Wide>(b.value));

        if (divided.size() > DecimalUtils::max_precision<ResultDecimal>)
            throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow: result bigger that {}", TypeName<ResultDecimal>);
        return ResultDecimal(sign_a * sign_b * DecimalOpHelpers::fromDigits<Wide>(divided));
    }
};

}

REGISTER_FUNCTION(DivideDecimals)
{
    FunctionDocumentation::Description description = R"(
Performs division on two decimals. Result value will be of type [Decimal256](/reference/data-types/decimal), or of type [Decimal512](/reference/data-types/decimal) if one of the arguments is a `Decimal512`.
Result scale can be explicitly specified by `result_scale` argument (const Integer in range `[0, 76]`, or `[0, 153]` for a `Decimal512` result). If not specified, the result scale is the max scale of given arguments.

<Note>
These function work significantly slower than usual `divide`.
In case you don't really need controlled precision and/or need fast computation, consider using [divide](#divide).
</Note>
    )";
    FunctionDocumentation::Syntax syntax = "divideDecimal(x, y[, result_scale])";
    FunctionDocumentation::Argument argument1 = {"x", "First value: [Decimal](/reference/data-types/decimal)."};
    FunctionDocumentation::Argument argument2 =   {"y", "Second value: [Decimal](/reference/data-types/decimal)."};
    FunctionDocumentation::Argument argument3 = {"result_scale", "Scale of result. Type [Int/UInt](/reference/data-types/int-uint)."};
    FunctionDocumentation::Arguments arguments = {argument1, argument2, argument3};
    FunctionDocumentation::ReturnedValue returned_value = {"The result of division with given scale.", {"Decimal256", "Decimal512"}};
    FunctionDocumentation::Example example1 = {"Example 1", "SELECT divideDecimal(toDecimal256(-12, 0), toDecimal32(2.1, 1), 10)", R"(
┌─divideDecimal(toDecimal256(-12, 0), toDecimal32(2.1, 1), 10)─┐
│                                                -5.7142857142 │
└──────────────────────────────────────────────────────────────┘
    )"};
    FunctionDocumentation::Example example2 = {"Example 2",
    R"(
SELECT toDecimal64(-12, 1) / toDecimal32(2.1, 1);
SELECT toDecimal64(-12, 1) as a, toDecimal32(2.1, 1) as b, divideDecimal(a, b, 1), divideDecimal(a, b, 5);
    )",
    R"(
┌─divide(toDecimal64(-12, 1), toDecimal32(2.1, 1))─┐
│                                             -5.7 │
└──────────────────────────────────────────────────┘
┌───a─┬───b─┬─divideDecimal(a, b, 1)─┬─divideDecimal(a, b, 5)─┐
│ -12 │ 2.1 │                   -5.7 │               -5.71428 │
└─────┴─────┴────────────────────────┴────────────────────────┘
    )"};
    FunctionDocumentation::Examples examples = {example1, example2};
    FunctionDocumentation::IntroducedIn introduced_in = {22, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Arithmetic;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
    factory.registerFunction<FunctionsDecimalArithmetics<DivideDecimalsImpl>>(documentation);
}

}
