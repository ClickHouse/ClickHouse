#include <DataTypes/DataTypeLowCardinality.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionUnaryArithmetic.h>
#include <DataTypes/NumberTraits.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

template <typename A>
struct BitNotImpl
{
    using ResultType = typename NumberTraits::ResultOfBitNot<A>::Type;
    static constexpr bool allow_string_or_fixed_string = true;
    /// `NativeNumber` does not cover the 128-, 256- and 512-bit integers, but `bitNot` supports them
    /// (`~` over the whole value), so they are listed explicitly.
    static constexpr auto signature =
        "(A : NativeNumber | UInt128 | Int128 | UInt256 | Int256 | UInt512 | Int512) -> nativeNumber(maxBits(A), anySigned(A), 0)"
        " OR (F : FixedString) -> F"
        " OR (String) -> String";

    static ResultType NO_SANITIZE_UNDEFINED apply(A a)
    {
        return static_cast<ResultType>(~static_cast<ResultType>(a));
    }

#if USE_EMBEDDED_COMPILER
    static constexpr bool compilable = true;

    static llvm::Value * compile(llvm::IRBuilder<> & b, llvm::Value * arg, bool)
    {
        if (!arg->getType()->isIntegerTy())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "BitNotImpl expected an integral type");
        return b.CreateNot(arg);
    }
#endif
};

struct NameBitNot { static constexpr auto name = "bitNot"; };
using FunctionBitNot = FunctionUnaryArithmetic<BitNotImpl, NameBitNot, true>;

}

template <>
bool FunctionBitNot::isInjective(const ColumnsWithTypeAndName & sample_columns) const
{
    /// Floating-point arguments are converted to integers before flipping the bits.
    return !sample_columns.empty() && !isFloat(removeLowCardinalityAndNullable(sample_columns.front().type));
}

template <>
bool FunctionBitNot::isInvolution(const ColumnsWithTypeAndName & sample_columns) const
{
    const WhichDataType which(removeLowCardinalityAndNullable(sample_columns[0].type));
    return which.isInteger() || which.isStringOrFixedString();
}

template <> struct FunctionUnaryArithmeticMonotonicity<NameBitNot>
{
    static bool has() { return false; }
    static IFunction::Monotonicity get(const IDataType &, const Field &, const Field &)
    {
        return {};
    }
};

REGISTER_FUNCTION(BitNot)
{
    FunctionDocumentation::Description description = "Performs the bitwise NOT operation.";
    FunctionDocumentation::Syntax syntax = "bitNot(a)";
    FunctionDocumentation::Arguments arguments = {
        {"a", "Value for which to apply bitwise NOT operation.", {"(U)Int*", "Float*", "String"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the result of `~a` i.e `a` with bits flipped."};
    FunctionDocumentation::Examples examples = {{"Usage example",
        R"(
SELECT
    CAST('5', 'UInt8') AS original,
    bin(original) AS original_binary,
    bitNot(original) AS result,
    bin(bitNot(original)) AS result_binary;
        )",
        R"(
┌─original─┬─original_binary─┬─result─┬─result_binary─┐
│        5 │ 00000101        │    250 │ 11111010      │
└──────────┴─────────────────┴────────┴───────────────┘
        )"}};
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Bit;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionBitNot>(documentation);
}

}
