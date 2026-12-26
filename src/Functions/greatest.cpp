#include <Functions/FunctionFactory.h>
#include <Functions/FunctionResultSetting.h>
#include <Core/Settings.h>
#include <Functions/FunctionBinaryArithmetic.h>
#include <Core/AccurateComparison.h>
#include <Functions/LeastGreatestGeneric.h>


namespace DB
{

#if USE_EMBEDDED_COMPILER
/// The code of the JIT of `GreatestBaseImpl`. It is not in the method of the struct, which is a function for every pair of types
/// of the arguments: the code does not depend on them, and the linker does not fold the copies of such a function.
static NO_INLINE llvm::Value * compileGreatest(llvm::IRBuilder<> & b, llvm::Value * left, llvm::Value * right, bool is_signed)
{
    if (!left->getType()->isIntegerTy())
    {
        /// Same as `apply`.
        auto * left_wins = b.CreateOr(b.CreateFCmpOGT(left, right), b.CreateFCmpUNO(right, right));
        return b.CreateSelect(left_wins, left, right);
    }

    auto * compare_value = is_signed ? b.CreateICmpSGT(left, right) : b.CreateICmpUGT(left, right);
    return b.CreateSelect(compare_value, left, right);
}
#endif

template <typename A, typename B>
struct GreatestBaseImpl
{
    using ResultType = NumberTraits::ResultOfGreatest<A, B>;
    /// `apply` converts both arguments to the result type and only then calculates, so the kernel of the result type
    /// gives the same on the columns converted in advance (see `FunctionBinaryArithmetic::executeNumeric`).
    static constexpr bool is_computed_in_result_type = true;
    static const constexpr bool allow_fixed_string = false;
    static const constexpr bool allow_string_integer = false;
    /// A constant argument is frequent, so there are loops for it: see `NumericKernels`.
    static constexpr bool has_left_constant_loop = true;
    static constexpr bool has_right_constant_loop = true;

    template <typename Result = ResultType>
    static Result apply(A a, B b)
    {
        const auto x = static_cast<Result>(a);
        const auto y = static_cast<Result>(b);
        /// Unlike the variadic form, a tie returns the right operand.
        return candidateReplacesBest<LeastGreatest::Greatest>(y, x) ? x : y;
    }

#if USE_EMBEDDED_COMPILER
    static constexpr bool compilable = true;

    static llvm::Value * compile(llvm::IRBuilder<> & b, llvm::Value * left, llvm::Value * right, bool is_signed)
    {
        return compileGreatest(b, left, right, is_signed);
    }
#endif
};

template <typename A, typename B>
struct GreatestSpecialImpl
{
    using ResultType = make_unsigned_t<A>;
    static const constexpr bool allow_fixed_string = false;
    static const constexpr bool allow_string_integer = false;
    /// A constant argument is frequent, so there are loops for it: see `NumericKernels`.
    static constexpr bool has_left_constant_loop = true;
    static constexpr bool has_right_constant_loop = true;

    template <typename Result = ResultType>
    static Result apply(A a, B b)
    {
        static_assert(std::is_same_v<Result, ResultType>, "ResultType != Result");
        return accurate::greaterOp(a, b) ? static_cast<Result>(a) : static_cast<Result>(b);
    }

#if USE_EMBEDDED_COMPILER
    static constexpr bool compilable = false; /// ???
#endif
};

template <typename A, typename B>
using GreatestImpl = std::conditional_t<!NumberTraits::LeastGreatestSpecialCase<A, B>, GreatestBaseImpl<A, B>, GreatestSpecialImpl<A, B>>;

struct NameGreatest { static constexpr auto name = "greatest"; };
using FunctionGreatest = FunctionBinaryArithmetic<GreatestImpl, NameGreatest>;

namespace Setting
{
extern const SettingsBool least_greatest_legacy_null_behavior;
extern const SettingsBool decimal_check_overflow;
extern const SettingsTimezone session_timezone;
}

/// `session_timezone`: the common type of a `Date32` and a `DateTime` is a `DateTime64` in the time zone of the session.
constexpr FunctionResultSetting result_settings[]
    = {Setting::least_greatest_legacy_null_behavior, Setting::decimal_check_overflow, Setting::session_timezone};

REGISTER_FUNCTION(Greatest)
{
    FunctionDocumentation::Description description = R"(
Returns the greatest value among the arguments.
`NULL` arguments are ignored.

- For arrays, returns the lexicographically greatest array.
- For `DateTime` types, the result type is promoted to the largest type (e.g., `DateTime64` if mixed with `DateTime32`).

<Note title="Use setting `least_greatest_legacy_null_behavior` to change `NULL` behavior">
Version [24.12](/resources/changelogs/oss/2024#a-id2412a-clickhouse-release-2412-2024-12-19) introduced a backwards-incompatible change such that `NULL` values are ignored, while previously it returned `NULL` if one of the arguments was `NULL`.
To retain the previous behavior, set setting `least_greatest_legacy_null_behavior` (default: `false`) to `true`.
</Note>
    )";
    FunctionDocumentation::Syntax syntax = "greatest(x1[, x2, ...])";
    FunctionDocumentation::Arguments arguments = {
        {"x1[, x2, ...]", "One or multiple values to compare. All arguments must be of comparable types.", {"Any"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the greatest value among the arguments, promoted to the largest compatible type.", {"Any"}};
    FunctionDocumentation::Examples examples = {
    {
        "Numeric types",
        R"(
-- The type returned is a Float64 as the UInt8 must be promoted to 64 bit for the comparison.
SELECT greatest(1, 2, toUInt8(3), 3.) AS result, toTypeName(result) AS type;
        )",
        R"(
┌─result─┬─type────┐
│      3 │ Float64 │
└────────┴─────────┘
        )"
    },
    {
        "Arrays",
        R"(
SELECT greatest(['hello'], ['there'], ['world']);
        )",
        R"(
┌─greatest(['hello'], ['there'], ['world'])─┐
│ ['world']                                 │
└───────────────────────────────────────────┘
        )"
    },
    {
        "DateTime types",
        R"(
-- The type returned is a DateTime64 as the DateTime32 must be promoted to 64 bit for the comparison.
SELECT greatest(toDateTime32('2025-01-02 12:00:00'), toDateTime64('2025-01-01 12:00:00.000', 3));
        )",
        R"(
┌─greatest(toDateTime32('2025-01-02 12:00:00'), toDateTime64('2025-01-01 12:00:00.000', 3))─┐
│                                                                   2025-01-02 12:00:00.000 │
└───────────────────────────────────────────────────────────────────────────────────────────┘
        )"
    }
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Conditional;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction(NameGreatest::name, &LeastGreatestOverloadResolver<LeastGreatest::Greatest, FunctionGreatest>::create, documentation, FunctionFactory::Case::Insensitive, result_settings);
}

}
