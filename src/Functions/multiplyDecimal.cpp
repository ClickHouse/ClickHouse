#include <Functions/DecimalMultiplication.h>
#include <Functions/FunctionsDecimalArithmetics.h>
#include <Functions/FunctionFactory.h>

namespace DB
{

namespace
{

struct MultiplyDecimalsImpl
{
    static constexpr auto name = "multiplyDecimal";
    static constexpr auto suitable_for_short_circuit = false;
    static constexpr bool valid_on_default_arguments = true;

    /// It is the multiplication operator with the result brought to the requested scale, the same implementation:
    /// the product is calculated exactly, and then the excessive digits of the fraction are discarded.
    /// The type of the result is `Decimal256`, or `Decimal512` when an argument is a `Decimal512`.
    static ColumnPtr executeOnColumns(const ColumnsWithTypeAndName & arguments, const DataTypePtr & result_type)
    {
        return multiplyDecimals(arguments[0], arguments[1], result_type, DecimalMultiplicationOverflow::Precision);
    }
};

}

REGISTER_FUNCTION(MultiplyDecimals)
{
    FunctionDocumentation::Description description = R"(
Performs multiplication on two decimals and brings the result to the specified scale. Result value will be of type [Decimal256](/reference/data-types/decimal), or of type [Decimal512](/reference/data-types/decimal) if one of the arguments is a `Decimal512`.
Result scale can be explicitly specified by `result_scale` argument (const Integer in range `[0, 76]`, or `[0, 153]` for a `Decimal512` result). If not specified, the result scale is the max scale of given arguments.

The product is calculated exactly, and then the excessive digits of the fraction are discarded (not rounded). An exception is thrown if the result has more digits than the precision of the result type.

<Note>
The multiplication operator ([multiply](#multiply)) returns the exact product of two decimals, with the scale of the sum of the scales of the arguments,
and it is the same implementation. Use `multiplyDecimal` when you need the result with another scale:
`multiplyDecimal(a, b, s)` is the same as `CAST(a * b AS Decimal(76, s))` (or `CAST(a * b AS Decimal(153, s))` if one of the arguments is a `Decimal512`), and it also works when the exact product does not fit into any `Decimal` type.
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
        {"The scale of the result", R"(
SELECT
    toDecimal64(-12.647987876, 9) AS a,
    toDecimal64(123.967645643, 9) AS b,
    a * b,
    multiplyDecimal(a, b),
    multiplyDecimal(a, b, 2);
        )", R"(
┌─────────────a─┬─────────────b─┬───────────multiply(a, b)─┬─multiplyDecimal(a, b)─┬─multiplyDecimal(a, b, 2)─┐
│ -12.647987876 │ 123.967645643 │ -1567.941279108928224268 │       -1567.941279108 │                 -1567.94 │
└───────────────┴───────────────┴──────────────────────────┴───────────────────────┴──────────────────────────┘
        )"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {22, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Arithmetic;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionsDecimalArithmetics<MultiplyDecimalsImpl>>(documentation);
}

}
