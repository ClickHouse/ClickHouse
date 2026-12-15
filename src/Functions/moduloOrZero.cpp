#include <Functions/FunctionFactory.h>
#include <Functions/FunctionResultSetting.h>
#include <Core/Settings.h>
#include <Functions/FunctionBinaryArithmetic.h>


namespace DB
{
namespace
{

template <typename A, typename B>
struct ModuloOrZeroImpl
{
    using ResultType = typename NumberTraits::ResultOfModulo<A, B>::Type;
    static const constexpr bool allow_fixed_string = false;
    static const constexpr bool allow_string_integer = false;
    /// A constant right argument is frequent, so there is a loop for it: see `NumericKernels`.
    static constexpr bool has_right_constant_loop = true;
    /// See the comment in ModuloImpl.
    static constexpr bool no_vectorize = !is_floating_point<ResultType>;

    /// Documentation-only — see `PlusImpl::signature_documentation`.
    static constexpr auto signature_documentation = "(Any, Any) -> Any";

    template <typename Result = ResultType>
    static Result apply(A a, B b)
    {
        if constexpr (is_floating_point<ResultType>)
        {
            /// This computation is similar to `fmod` but the latter is not inlined and has 40 times worse performance.
            return ResultType(a) - trunc(ResultType(a) / ResultType(b)) * ResultType(b);
        }
        else
        {
            if (unlikely(divisionLeadsToFPE(a, b)))
                return 0;

            return ModuloImpl<A, B>::template apply<Result>(a, b);
        }
    }

#if USE_EMBEDDED_COMPILER
    static constexpr bool compilable = false; /// TODO implement the checks
#endif
};

struct NameModuloOrZero { static constexpr auto name = "moduloOrZero"; };
using FunctionModuloOrZero = BinaryArithmeticOverloadResolver<ModuloOrZeroImpl, NameModuloOrZero>;

}

namespace Setting
{
extern const SettingsBool decimal_check_overflow;
}

constexpr FunctionResultSetting result_settings[] = {Setting::decimal_check_overflow};

REGISTER_FUNCTION(ModuloOrZero)
{
    FunctionDocumentation::Description description = R"(
Like modulo but returns zero instead of an exception for integer results when the operation would otherwise raise an
exception. For floating-point results, a zero divisor produces `NaN`.
    )";
    FunctionDocumentation::Syntax syntax = "moduloOrZero(a, b)";
    FunctionDocumentation::Arguments arguments =
    {
        {"a", "The dividend.", {"(U)Int*", "Float*"}},
        {"b", "The divisor (modulus).", {"(U)Int*", "Float*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {R"(
Returns the remainder of `a % b`. For integer results, returns `0` when the operation would otherwise raise an exception.
For floating-point results, a zero divisor produces `NaN`.
    )"};
    FunctionDocumentation::Examples examples = {
        {"Integer zero divisor", "SELECT moduloOrZero(5, 0)", "0"},
        {"Floating-point zero divisor", "SELECT moduloOrZero(toFloat64(5), toFloat64(0))", "nan"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {20, 3};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Arithmetic;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction(NameModuloOrZero::name, &FunctionModuloOrZero::create, documentation, FunctionFactory::Case::Sensitive, result_settings);
}

}
