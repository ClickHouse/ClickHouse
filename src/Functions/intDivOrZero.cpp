#include <Functions/FunctionFactory.h>
#include <Functions/FunctionResultSetting.h>
#include <Core/Settings.h>
#include <Functions/FunctionBinaryArithmetic.h>


namespace DB
{

template <typename A, typename B>
struct DivideIntegralOrZeroImpl
{
    using ResultType = typename NumberTraits::ResultOfIntegerDivision<A, B>::Type;
    static const constexpr bool allow_fixed_string = false;
    static const constexpr bool allow_string_integer = false;
    /// A constant right argument is frequent, so there is a loop for it: see `NumericKernels`.
    static constexpr bool has_right_constant_loop = true;
    /// See the comment in DivideIntegralImpl.
    static constexpr bool no_vectorize = true;

    /// Documentation-only — see `PlusImpl::signature_documentation`.
    static constexpr auto signature_documentation = "(Any, Any) -> Any";

    template <typename Result = ResultType>
    static Result apply(A a, B b)
    {
        /// Use `integerDivisionLeadsToFPE` (not `divisionLeadsToFPE`) so the FPE precheck accounts for
        /// the same operand casts that `DivideIntegralImpl::apply` performs. Otherwise mixed
        /// signed/unsigned operands such as `intDivOrZero(Int8(-128), UInt8(255))` (evaluated as
        /// `Int8(-128) / Int8(-1)`) would raise `ILLEGAL_DIVISION` instead of returning zero.
        if (unlikely(integerDivisionLeadsToFPE(a, b)))
            return 0;

        return DivideIntegralImpl<A, B>::template apply<Result>(a, b);
    }

#if USE_EMBEDDED_COMPILER
    static constexpr bool compilable = false; /// TODO implement the checks
#endif
};

struct NameIntDivOrZero { static constexpr auto name = "intDivOrZero"; };
using FunctionIntDivOrZero = BinaryArithmeticOverloadResolver<DivideIntegralOrZeroImpl, NameIntDivOrZero>;

namespace Setting
{
extern const SettingsBool decimal_check_overflow;
}

constexpr FunctionResultSetting result_settings[] = {Setting::decimal_check_overflow};

REGISTER_FUNCTION(IntDivOrZero)
{
    FunctionDocumentation::Description description = R"(
Same as `intDiv` but returns zero when dividing by zero or when dividing a
minimal negative number by minus one.
    )";
    FunctionDocumentation::Syntax syntax = "intDivOrZero(a, b)";
    FunctionDocumentation::Arguments arguments =
    {
        {"a", "Left hand operand.", {"(U)Int*"}},
        {"b", "Right hand operand.", {"(U)Int*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Result of integer division of a and b, or zero."};
    FunctionDocumentation::Examples examples =
    {
        {"Integer division by zero", "SELECT intDivOrZero(1, 0)", "0"},
        {"Dividing a minimal negative number by minus 1", "SELECT intDivOrZero(0.05, -1)", "0"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Arithmetic;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction(NameIntDivOrZero::name, &FunctionIntDivOrZero::create, documentation, FunctionFactory::Case::Sensitive, result_settings);
}

}
