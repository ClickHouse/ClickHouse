#include <Functions/FunctionFactory.h>
#include <Functions/FunctionBinaryArithmetic.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

#if USE_EMBEDDED_COMPILER
/// The code of the JIT of `BitOrImpl`. It is not in the method of the struct, which is a function for every pair of types
/// of the arguments: the code does not depend on them, and the linker does not fold the copies of such a function.
NO_INLINE llvm::Value * compileBitOr(llvm::IRBuilder<> & b, llvm::Value * left, llvm::Value * right, bool /*is_signed*/)
{
    if (!left->getType()->isIntegerTy())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "BitOrImpl expected an integral type");
    return b.CreateOr(left, right);
}
#endif

template <typename A, typename B>
struct BitOrImpl
{
    using ResultType = typename NumberTraits::ResultOfBit<A, B>::Type;
    /// `apply` converts both arguments to the result type and only then calculates, so the kernel of the result type
    /// gives the same on the columns converted in advance (see `FunctionBinaryArithmetic::executeNumeric`).
    static constexpr bool is_computed_in_result_type = true;
    static constexpr bool allow_fixed_string = true;
    static constexpr bool allow_string_integer = false;
    /// A constant argument is frequent, so there are loops for it: see `NumericKernels`.
    static constexpr bool has_left_constant_loop = true;
    static constexpr bool has_right_constant_loop = true;
    static constexpr bool is_commutative = true;
    /// Documentation-only: the legacy validator stays authoritative, including
    /// the `IPv4`/`IPv6` casts the DSL can't express yet; see `bitAnd.cpp`.
    static constexpr auto signature_documentation =
        "(A : Integer, B : Integer) -> nativeNumber(maxBits(A, B), anySigned(A, B), 0)"
        " OR (F : FixedString, FixedString) -> F";

    template <typename Result = ResultType>
    static Result apply(A a, B b)
    {
        return static_cast<Result>(a) | static_cast<Result>(b);
    }

#if USE_EMBEDDED_COMPILER
    static constexpr bool compilable = true;

    static llvm::Value * compile(llvm::IRBuilder<> & b, llvm::Value * left, llvm::Value * right, bool is_signed)
    {
        return compileBitOr(b, left, right, is_signed);
    }
#endif
};

struct NameBitOr { static constexpr auto name = "bitOr"; };
using FunctionBitOr = BinaryArithmeticOverloadResolver<BitOrImpl, NameBitOr, true, false>;

}

REGISTER_FUNCTION(BitOr)
{
    FunctionDocumentation::Description description = "Performs bitwise OR operation between two values.";
    FunctionDocumentation::Syntax syntax = "bitOr(a, b)";
    FunctionDocumentation::Arguments arguments = {
        {"a", "First value.", {"(U)Int*", "Float*"}},
        {"b", "Second value.", {"(U)Int*", "Float*"}},
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the result of bitwise operation `a OR b`"};
    FunctionDocumentation::Examples examples = {{"Usage example",
        R"(
CREATE TABLE bits
(
    `a` UInt8,
    `b` UInt8
)
ENGINE = Memory;

INSERT INTO bits VALUES (0, 0), (0, 1), (1, 0), (1, 1);

SELECT
    a,
    b,
    bitOr(a, b)
FROM bits;
        )",
        R"(
┌─a─┬─b─┬─bitOr(a, b)─┐
│ 0 │ 0 │           0 │
│ 0 │ 1 │           1 │
│ 1 │ 0 │           1 │
│ 1 │ 1 │           1 │
└───┴───┴─────────────┘
        )"}};
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Bit;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionBitOr>(documentation);
    factory.registerAlias("bitwise_or", "bitOr", FunctionFactory::Case::Insensitive);
}

}
