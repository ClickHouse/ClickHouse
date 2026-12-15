#include <Functions/FunctionBinaryArithmetic.h>
#include <Functions/FunctionFactory.h>
#include <Functions/FunctionResultSetting.h>
#include <Core/Settings.h>
#include <Functions/midpoint.h>

namespace DB
{

#if USE_EMBEDDED_COMPILER
NO_INLINE llvm::Value * compileMidpoint(llvm::IRBuilder<> & b, llvm::Value * left, llvm::Value * right, bool is_signed)
{
    auto * ty = left->getType();

    /// Floating point
    if (!ty->isIntegerTy())
    {
        auto * sum = b.CreateFAdd(left, right);
        auto * two = llvm::ConstantFP::get(ty, 2.0);
        return b.CreateFDiv(sum, two);
    }

    /// Integer: overflow-safe midpoint at the operand width, mirroring `apply`.
    /// `(x & y) + ((x ^ y) >> 1)` is floor((x + y) / 2) and cannot overflow.
    auto * and_xy = b.CreateAnd(left, right);
    auto * xor_xy = b.CreateXor(left, right);
    auto * half = is_signed ? b.CreateAShr(xor_xy, 1) : b.CreateLShr(xor_xy, 1);
    auto * floor_avg = b.CreateAdd(and_xy, half);

    /// Unsigned: trunc-toward-zero and floor coincide.
    if (!is_signed)
        return floor_avg;

    /// Signed: `midpoint` rounds toward zero, which exceeds floor by one exactly when the
    /// sum is odd and negative. The low bit of `x ^ y` is the low bit of the sum.
    auto * zero = llvm::ConstantInt::get(ty, 0);
    auto * one = llvm::ConstantInt::get(ty, 1);
    auto * sum_odd = b.CreateICmpNE(b.CreateAnd(xor_xy, one), zero);
    auto * left_negative = b.CreateICmpSLT(left, zero);
    auto * right_negative = b.CreateICmpSLT(right, zero);
    /// Equal signs: the sum has that sign. Opposite signs: `left + right` cannot overflow, so
    /// its sign bit is the sign of the sum. IR is not lazy, so this add is evaluated even when
    /// the signs are equal and must be allowed to wrap: no `nsw`/`nuw`.
    auto * sum_negative = b.CreateSelect(
        b.CreateICmpEQ(left_negative, right_negative),
        left_negative,
        b.CreateICmpSLT(b.CreateAdd(left, right), zero));

    return b.CreateAdd(floor_avg, b.CreateZExt(b.CreateAnd(sum_odd, sum_negative), ty));
}
#endif

struct NameMidpoint
{
    static constexpr auto name = "midpoint";
};
using FunctionMidpointBinary = FunctionBinaryArithmetic<MidpointImpl, NameMidpoint>;

namespace Setting
{
extern const SettingsBool decimal_check_overflow;
extern const SettingsTimezone session_timezone;
}

/// `session_timezone`: the common type of a `Date32` and a `DateTime` is a `DateTime64` in the time zone of the session.
constexpr FunctionResultSetting result_settings[] = {Setting::decimal_check_overflow, Setting::session_timezone};

REGISTER_FUNCTION(Midpoint)
{
    FunctionDocumentation::Description description = R"(
Computes and returns the average value of the provided arguments.
Supports numerical and temporal types.
    )";
    FunctionDocumentation::Syntax syntax = "midpoint(x1[, x2, ...])";
    FunctionDocumentation::Arguments arguments = {{"x1[, x2, ...]", "Accepts a single value or multiple values for averaging."}};
    FunctionDocumentation::ReturnedValue returned_value
        = {"Returns the average value of the provided arguments, promoted to the largest compatible type."};
    FunctionDocumentation::Examples examples
        = {{"Numeric types",
            R"(
SELECT midpoint(1, toUInt8(3), 0.5) AS result, toTypeName(result) AS type;
-- The type returned is a Float64 as the UInt8 must be promoted to 64 bit for the comparison.
        )",
            R"(
┌─result─┬─type────┐
│    1.5 │ Float64 │
└────────┴─────────┘
        )"},
           {"Decimal types",
            R"(
SELECT midpoint(toDecimal32(1.5, 2), toDecimal32(1, 1), 2) AS result, toTypeName(result) AS type;
        )",
            R"(
┌─result─┬─type──────────┐
│    1.5 │ Decimal(9, 2) │
└────────┴───────────────┘
        )"},
           {"Date types",
            R"(
SELECT midpoint(toDate('2025-01-01'), toDate('2025-01-05')) AS result, toTypeName(result) AS type;
        )",
            R"(
┌─────result─┬─type─┐
│ 2025-01-03 │ Date │
└────────────┴──────┘
        )"},
           {"DateTime types",
            R"(
SELECT midpoint(toDateTime('2025-01-01 00:00:00'), toDateTime('2025-01-03 12:00:00')) AS result, toTypeName(result) AS type;
        )",
            R"(
┌──────────────result─┬─type─────┐
│ 2025-01-02 06:00:00 │ DateTime │
└─────────────────────┴──────────┘
        )"},
           {"Time64 types",
            R"(
SELECT midpoint(toTime64('12:00:00', 0), toTime64('14:00:00', 0)) AS result, toTypeName(result) AS type;
        )",
            R"(
┌───result─┬─type──────┐
│ 13:00:00 │ Time64(0) │
└──────────┴───────────┘
        )"}};
    FunctionDocumentation::IntroducedIn introduced_in = {25, 11};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Arithmetic;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction("midpoint", &MidpointResolver<FunctionMidpointBinary>::create, documentation, FunctionFactory::Case::Insensitive, result_settings);
}

}
