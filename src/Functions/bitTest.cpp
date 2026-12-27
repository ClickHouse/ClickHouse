#include <Functions/FunctionFactory.h>
#include <Functions/FunctionBinaryArithmetic.h>
#include <base/wide_integer_to_string.h>


namespace DB
{
namespace ErrorCodes
{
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
    using ResultType = std::conditional_t<is_big_int_v<B>, NumberTraits::Error, UInt8>;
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
        using AInteger = typename NumberTraits::ToInteger<A>::Type;
        using BInteger = typename NumberTraits::ToInteger<B>::Type;
        AInteger a_int = a;
        BInteger b_int = b;
        const Int64 max_position = static_cast<Int64>((8 * sizeof(a)) - 1);
        bool position_out_of_bounds = false;
        if constexpr (is_signed_v<BInteger>)
            position_out_of_bounds = b_int < 0 || b_int > max_position;
        else
            position_out_of_bounds = b_int > static_cast<BInteger>(max_position);

        if (position_out_of_bounds) [[unlikely]]
        {
            /// The value is widened to 64 bits, so that there are few instances of the function and not one for every type.
            if constexpr (is_big_int_v<AInteger>)
                throwBitPositionOutOfBound(static_cast<UInt32>(max_position), a_int);
            else
            {
                using WideValue = std::conditional_t<is_signed_v<AInteger>, Int64, UInt64>;
                throwBitPositionOutOfBound(static_cast<UInt32>(max_position), static_cast<WideValue>(a_int));
            }
        }
        return static_cast<Result>((a_int >> b_int) & 1);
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
        {"a", "Number to convert.", {"(U)Int8/16/32/64/128/256/512"}},
        {"i", "Position of the bit to return.", {"(U)Int8/16/32/64"}},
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
