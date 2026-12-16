#include <Functions/FunctionFactory.h>
#include <Functions/FunctionResultSetting.h>
#include <Core/Settings.h>
#include <Functions/FunctionBinaryArithmetic.h>
#include <base/arithmeticOverflow.h>

namespace DB
{

#if USE_EMBEDDED_COMPILER
/// The code of the JIT of `MinusImpl`. It is not in the method of the struct, which is a function for every pair of types
/// of the arguments: the code does not depend on them, and the linker does not fold the copies of such a function.
static NO_INLINE llvm::Value * compileMinus(llvm::IRBuilder<> & b, llvm::Value * left, llvm::Value * right, bool /*is_signed*/)
{
    return left->getType()->isIntegerTy() ? b.CreateSub(left, right) : b.CreateFSub(left, right);
}
#endif

template <typename A, typename B>
struct MinusImpl
{
    using ResultType = typename NumberTraits::ResultOfSubtraction<A, B>::Type;
    static const constexpr bool allow_fixed_string = false;
    static const constexpr bool allow_string_integer = false;
    /// A constant argument is frequent, so there are loops for it: see `NumericKernels`.
    static constexpr bool has_left_constant_loop = true;
    static constexpr bool has_right_constant_loop = true;
    /// See `PlusImpl::no_vectorize`.
    static constexpr bool no_vectorize = sizeof(ResultType) > 16;

    /// Documentation-only — see `PlusImpl::signature_documentation`.
    static constexpr auto signature_documentation = "(Any, Any) -> Any";

    template <typename Result = ResultType>
    static NO_SANITIZE_UNDEFINED Result apply(A a, B b)
    {
        if constexpr (is_big_int_v<A> || is_big_int_v<B>)
        {
            using CastA = std::conditional_t<is_floating_point<B>, B, A>;
            using CastB = std::conditional_t<is_floating_point<A>, A, B>;

            return static_cast<Result>(static_cast<CastA>(a)) - static_cast<Result>(static_cast<CastB>(b));
        }
        else
            return static_cast<Result>(a) - static_cast<Result>(b);
    }

    /// Apply operation and check overflow. It's used for Deciamal operations. @returns true if overflowed, false otherwise.
    template <typename Result = ResultType>
    static bool apply(A a, B b, Result & c)
    {
        return common::subOverflow(static_cast<Result>(a), b, c);
    }

#if USE_EMBEDDED_COMPILER
    static constexpr bool compilable = true;

    static llvm::Value * compile(llvm::IRBuilder<> & b, llvm::Value * left, llvm::Value * right, bool is_signed)
    {
        return compileMinus(b, left, right, is_signed);
    }
#endif
};

struct NameMinus { static constexpr auto name = "minus"; };
using FunctionMinus = BinaryArithmeticOverloadResolver<MinusImpl, NameMinus>;

namespace Setting
{
extern const SettingsBool decimal_check_overflow;
extern const SettingsDateTimeOverflowBehavior date_time_overflow_behavior;
extern const SettingsTimezone session_timezone;
}

/// `session_timezone`: a `Date` plus a `Time` or an interval shorter than a day is a time in the time zone of the session.
constexpr FunctionResultSetting result_settings[]
    = {Setting::decimal_check_overflow, Setting::date_time_overflow_behavior, Setting::session_timezone};

REGISTER_FUNCTION(Minus)
{
    FunctionDocumentation::Description description = R"(
Calculates the difference of two values `a` and `b`. The result is always signed.
Similar to plus, it is possible to subtract an integer from a date or date with time.
Additionally, subtraction between date with time is supported, resulting in the time difference between them.
It is also possible to subtract a `Time` or `Time64` from a `DateTime` or `DateTime64`;
the time value is applied as an offset in seconds. `DateTime` minus `Time` produces
a `DateTime`, any combination involving `DateTime64` or `Time64` produces a `DateTime64`
with the maximum scale of the two arguments.
    )";
    FunctionDocumentation::Syntax syntax = "minus(x, y)";
    FunctionDocumentation::Arguments arguments =
    {
        {"x", "Minuend."},
        {"y", "Subtrahend."}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"x minus y"};
    FunctionDocumentation::Examples examples = {
        {"Subtracting two numbers", "SELECT minus(10, 5)", "5"},
        {"Subtracting an integer and a date", "SELECT minus(toDate('2025-01-01'),5)", "2024-12-27"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Arithmetic;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction(NameMinus::name, &FunctionMinus::create, documentation, FunctionFactory::Case::Sensitive, result_settings);
}

}
