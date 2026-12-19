#include <Functions/FunctionsDecimalArithmetics.h>
#include <Functions/FunctionFactory.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int DECIMAL_OVERFLOW;
}

namespace
{

struct MultiplyDecimalsImpl
{
    static constexpr auto name = "multiplyDecimal";
    static constexpr auto suitable_for_short_circuit = false;
    static constexpr bool valid_on_default_arguments = true;

    template <typename ResultDecimal>
    static auto prepare(UInt16 scale_a, UInt16 scale_b, UInt16 result_scale)
    {
        return [=](auto a, auto b) { return execute<ResultDecimal>(a, b, scale_a, scale_b, result_scale); };
    }

    /// `ResultDecimal` is `Decimal256`, or `Decimal512` when an argument is a `Decimal512`.
    template <typename ResultDecimal, typename FirstType, typename SecondType>
    static ResultDecimal
    execute(FirstType a, SecondType b, UInt16 scale_a, UInt16 scale_b, UInt16 result_scale)
    {
        using Wide = typename ResultDecimal::NativeType;

        if (a.value == 0 || b.value == 0)
            return ResultDecimal(0);

        Wide sign_a = a.value < 0 ? -1 : 1;
        Wide sign_b = b.value < 0 ? -1 : 1;

        VectorWithMemoryTracking<UInt8> a_digits = DecimalOpHelpers::digitsOfMagnitude<Wide>(a.value);
        VectorWithMemoryTracking<UInt8> b_digits = DecimalOpHelpers::digitsOfMagnitude<Wide>(b.value);

        VectorWithMemoryTracking<UInt8> multiplied = DecimalOpHelpers::multiply(a_digits, b_digits);

        UInt16 product_scale = scale_a + scale_b;
        while (product_scale < result_scale)
        {
            multiplied.push_back(0);
            ++product_scale;
        }

        while (product_scale > result_scale&& !multiplied.empty())
        {
            multiplied.pop_back();
            --product_scale;
        }

        if (multiplied.empty())
            return ResultDecimal(0);

        if (multiplied.size() > DecimalUtils::max_precision<ResultDecimal>)
            throw DB::Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow: result bigger that {}", TypeName<ResultDecimal>);

        return ResultDecimal(sign_a * sign_b * DecimalOpHelpers::fromDigits<Wide>(multiplied));
    }
};

}

REGISTER_FUNCTION(MultiplyDecimals)
{
    FunctionDocumentation::Description description = R"(
Performs multiplication on two decimals. Result value will be of type [Decimal256](/reference/data-types/decimal), or of type [Decimal512](/reference/data-types/decimal) if one of the arguments is a `Decimal512`.
Result scale can be explicitly specified by `result_scale` argument (const Integer in range `[0, 76]`, or `[0, 153]` for a `Decimal512` result). If not specified, the result scale is the max scale of given arguments.

<Note>
These functions work significantly slower than usual `multiply`.
In case you don't really need controlled precision and/or need fast computation, consider using [multiply](#multiply)
</Note>
    )";
    FunctionDocumentation::Syntax syntax = "multiplyDecimal(a, b[, result_scale])";
    FunctionDocumentation::Arguments arguments = {
        {"a", "First value.", {"Decimal"}},
        {"b", "Second value.", {"Decimal"}},
        {"result_scale", "Scale of result.", {"(U)Int*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"The result of multiplication with the given scale. Type:", {"Decimal256", "Decimal512"}};
    FunctionDocumentation::Examples examples = {
        {"Usage example", "SELECT multiplyDecimal(toDecimal256(-12, 0), toDecimal32(-2.1, 1), 1)", "25.2"},
        {"Difference with regular multiplication", R"(
SELECT multiply(toDecimal64(-12.647, 3), toDecimal32(2.1239, 4));
SELECT multiplyDecimal(toDecimal64(-12.647, 3), toDecimal32(2.1239, 4));
        )", R"(
┌─multiply(toDecimal64(-12.647, 3), toDecimal32(2.1239, 4))─┐
│                                               -26.8609633 │
└───────────────────────────────────────────────────────────┘
┌─multiplyDecimal(toDecimal64(-12.647, 3), toDecimal32(2.1239, 4))─┐
│                                                         -26.8609 │
└──────────────────────────────────────────────────────────────────┘
        )"},
        {"No overflow with multiplyDecimal", R"(
SELECT
    toDecimal64(-12.647987876, 9) AS a,
    toDecimal64(123.967645643, 9) AS b,
    multiplyDecimal(a, b);
        )", R"(
┌─────────────a─┬─────────────b─┬─multiplyDecimal(a, b)─┐
│ -12.647987876 │ 123.967645643 │       -1567.941279108 │
└───────────────┴───────────────┴───────────────────────┘
        )"},
        {"Decimal overflow with regular multiplication", R"(
SELECT
    toDecimal64(-12.647987876, 9) AS a,
    toDecimal64(123.967645643, 9) AS b,
    a * b;
        )", R"(
Received exception:
Code: 407. DB::Exception: Decimal math overflow. (DECIMAL_OVERFLOW)
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {22, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Arithmetic;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionsDecimalArithmetics<MultiplyDecimalsImpl>>(documentation);
}

}
