#include <Functions/FunctionFactory.h>
#include <Functions/FunctionBinaryArithmetic.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int PARAMETER_OUT_OF_BOUND;
}

namespace
{

/// The exception is thrown outside of `BitTestImpl::apply`, so that `apply` is two instructions and a comparison,
/// and the compiler inlines it into the loops over the columns. With the exception and the strings of its message
/// inside, `apply` was a function with a stack protector that the loops called for every row.
template <typename Value>
[[noreturn]] NO_INLINE void throwBitPositionOutOfBound(UInt32 max_position, Value value)
{
    throw Exception(ErrorCodes::PARAMETER_OUT_OF_BOUND,
                    "The bit position argument needs to a positive value and less or equal to {} for integer {}",
                    max_position, value);
}

template <typename A, typename B>
struct BitTestImpl
{
    using ResultType = UInt8;
    static const constexpr bool allow_fixed_string = false;
    static const constexpr bool allow_string_integer = false;
    /// A constant right argument is frequent, so there is a loop for it: see `NumericKernels`.
    static constexpr bool has_right_constant_loop = true;
    /// Documentation-only: the legacy validator stays authoritative, including
    /// the `IPv4`/`IPv6` casts the DSL can't express yet; see `bitAnd.cpp`.
    static constexpr auto signature_documentation =
        /// Float arguments are rejected by the runtime (`valid_on_float_arguments=false`);
        /// see the matching comment in `bitAnd.cpp`.
        "(Integer, NativeInteger) -> UInt8";

    template <typename Result = ResultType>
    static Result apply(A a [[maybe_unused]], B b [[maybe_unused]])
    {
        if constexpr (is_big_int_v<A> || is_big_int_v<B>)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "bitTest is not implemented for big integers as second argument");
        else
        {
            typename NumberTraits::ToInteger<A>::Type a_int = a;
            typename NumberTraits::ToInteger<B>::Type b_int = b;
            const auto max_position = static_cast<decltype(b)>((8 * sizeof(a)) - 1);
            if (b_int > max_position || b_int < 0) [[unlikely]]
            {
                /// The value is widened to 64 bits, so that there are two instances of the function and not one for every type.
                using WideValue = std::conditional_t<is_signed_v<decltype(a_int)>, Int64, UInt64>;
                throwBitPositionOutOfBound(static_cast<UInt32>(max_position), static_cast<WideValue>(a_int));
            }
            return (a_int >> b_int) & 1;
        }
    }

#if USE_EMBEDDED_COMPILER
    static constexpr bool compilable = false; /// TODO
#endif
};

struct NameBitTest { static constexpr auto name = "bitTest"; };
using FunctionBitTest = BinaryArithmeticOverloadResolver<BitTestImpl, NameBitTest, true, false>;

}

REGISTER_FUNCTION(BitTest)
{
    FunctionDocumentation::Description description = "Takes any number and converts it into [binary form](https://en.wikipedia.org/wiki/Binary_number), then returns the value of the bit at a specified position. Counting is done right-to-left, starting at 0.";
    FunctionDocumentation::Syntax syntax = "bitTest(a, i)";
    FunctionDocumentation::Arguments arguments = {
        {"a", "Number to convert.", {"(U)Int8/16/32/64", "Float*"}},
        {"i", "Position of the bit to return.", {"(U)Int8/16/32/64", "Float*"}},
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the value of the bit at position `i` in the binary representation of `a`", {"UInt8"}};
    FunctionDocumentation::Examples examples = {{"Usage example", "SELECT bin(2), bitTest(2, 1);",
        R"(
┌─bin(2)───┬─bitTest(2, 1)─┐
│ 00000010 │             1 │
└──────────┴───────────────┘
        )"}};
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Bit;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionBitTest>(documentation);
}

}
