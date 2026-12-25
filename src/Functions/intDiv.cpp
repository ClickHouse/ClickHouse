#include <Functions/FunctionFactory.h>
#include <Functions/FunctionBinaryArithmetic.h>

#include <Functions/divideImpl.h>

#include <optional>


namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_DIVISION;
}

namespace
{

/// Optimizations for integer division by a constant.

template <typename A, typename B>
struct DivideIntegralByConstantImpl
    : BinaryOperation<A, B, DivideIntegralImpl<A, B>>
{
    using Op = DivideIntegralImpl<A, B>;
    using ResultType = typename Op::ResultType;
    static const constexpr bool allow_fixed_string = false;
    static const constexpr bool allow_string_integer = false;

    static constexpr bool signed_by_unsigned = is_signed_v<A> && !is_signed_v<B>;
    /// `DivideIntegralImpl` reinterprets an unsigned divisor as signed when it is as wide as the dividend.
    static_assert(!signed_by_unsigned || sizeof(B) < sizeof(A));

    template <OpCase op_case>
    static void NO_INLINE process(const A * __restrict a, const B * __restrict b, ResultType * __restrict c, size_t size, std::optional<NullMapView> right_nullmap)
    {
        if constexpr (op_case == OpCase::RightConstant)
        {
            if (right_nullmap && (*right_nullmap)[0])
                return;

            /// As in the generic loop, a zero divisor fails for a row, not for an empty column.
            if constexpr (signed_by_unsigned)
            {
                if (size == 0)
                    return;
            }

            vectorConstant(a, *b, c, size);
        }
        else if constexpr (signed_by_unsigned)
        {
            BinaryOperation<A, B, Op>::template process<op_case>(a, b, c, size, right_nullmap);
        }
        else
        {
            if (right_nullmap)
            {
                for (size_t i = 0; i < size; ++i)
                    if ((*right_nullmap)[i])
                        c[i] = ResultType();
                    else
                        apply<op_case>(a, b, c, i);
            }
            else
                for (size_t i = 0; i < size; ++i)
                    apply<op_case>(a, b, c, i);
        }
    }

    static ResultType process(A a, B b) { return Op::template apply<ResultType>(a, b); }

    static void NO_INLINE NO_SANITIZE_UNDEFINED vectorConstant(const A * __restrict a_pos, B b, ResultType * __restrict c_pos, size_t size)
    {
        /// Division by -1. By the way, we avoid FPE by division of the largest negative number by -1.
        if constexpr (is_signed_v<B>)
        {
            if (b == -1) [[unlikely]]
            {
                /// The quotient of the minimal signed number by -1 does not fit in the result type,
                /// so this case must be an exception, same as `throwIfDivisionLeadsToFPE` in the
                /// generic and constant-folded paths. Silently wrapping it would place the wrapped
                /// value out of order in an otherwise monotonic result, and consumers relying on the
                /// monotonicity of `intDiv` by a constant (e.g. reading in order for
                /// `ORDER BY intDiv(key, -1)`) would then work on a stream that is not actually
                /// sorted: a logical error in `DistinctSortedStreamTransform` in debug builds,
                /// wrong query results in release builds.
                using SignedA = make_signed_t<A>;
                bool has_min = false;
                for (size_t i = 0; i < size; ++i)
                {
                    has_min |= static_cast<SignedA>(a_pos[i]) == std::numeric_limits<SignedA>::min();
                    c_pos[i] = -make_unsigned_t<A>(a_pos[i]);   /// Avoid UBSan report in signed integer overflow.
                }
                if (has_min) [[unlikely]]
                    throw Exception(ErrorCodes::ILLEGAL_DIVISION, "Division of minimal signed number by minus one");
                return;
            }
        }

        /// Division with too large divisor.
        if (b > std::numeric_limits<A>::max()) [[unlikely]]
        {
            /// The minimal signed number is one larger in magnitude than the maximal one, so its quotient by `max(A) + 1` is -1.
            if constexpr (is_signed_v<A> && is_signed_v<B> && sizeof(B) > sizeof(A))
            {
                if (b == static_cast<B>(std::numeric_limits<A>::max()) + 1)
                {
                    for (size_t i = 0; i < size; ++i)
                        c_pos[i] = a_pos[i] == std::numeric_limits<A>::lowest() ? -1 : 0;
                    return;
                }
            }

            for (size_t i = 0; i < size; ++i)
                c_pos[i] = 0;
            return;
        }
        else
        {
            if constexpr (std::is_signed_v<A> && std::is_signed_v<B>)
            {
                if (b < std::numeric_limits<A>::lowest()) [[unlikely]]
                {
                    for (size_t i = 0; i < size; ++i)
                        c_pos[i] = 0;
                    return;
                }
            }
        }

        if (static_cast<A>(b) == 0) [[unlikely]]
            throw Exception(ErrorCodes::ILLEGAL_DIVISION, "Division by zero");

        divideImpl(a_pos, b, c_pos, size);
    }

private:
    template <OpCase op_case>
    static void apply(const A * __restrict a, const B * __restrict b, ResultType * __restrict c, size_t i)
    {
        if constexpr (op_case == OpCase::Vector)
            c[i] = Op::template apply<ResultType>(a[i], b[i]);
        else
            c[i] = Op::template apply<ResultType>(*a, b[i]);
    }
};

/** Specializations are specified for dividing numbers of the type UInt64, UInt32, Int64, Int32 by the numbers of the same sign.
  * Also Int64 and Int32 by narrower unsigned numbers.
  * Can be expanded to all possible combinations, but more code is needed.
  */

}

namespace impl_
{
template <> struct BinaryOperationImpl<UInt64, UInt8, DivideIntegralImpl<UInt64, UInt8>> : DivideIntegralByConstantImpl<UInt64, UInt8> {};
template <> struct BinaryOperationImpl<UInt64, UInt16, DivideIntegralImpl<UInt64, UInt16>> : DivideIntegralByConstantImpl<UInt64, UInt16> {};
template <> struct BinaryOperationImpl<UInt64, UInt32, DivideIntegralImpl<UInt64, UInt32>> : DivideIntegralByConstantImpl<UInt64, UInt32> {};
template <> struct BinaryOperationImpl<UInt64, UInt64, DivideIntegralImpl<UInt64, UInt64>> : DivideIntegralByConstantImpl<UInt64, UInt64> {};

template <> struct BinaryOperationImpl<UInt32, UInt8, DivideIntegralImpl<UInt32, UInt8>> : DivideIntegralByConstantImpl<UInt32, UInt8> {};
template <> struct BinaryOperationImpl<UInt32, UInt16, DivideIntegralImpl<UInt32, UInt16>> : DivideIntegralByConstantImpl<UInt32, UInt16> {};
template <> struct BinaryOperationImpl<UInt32, UInt32, DivideIntegralImpl<UInt32, UInt32>> : DivideIntegralByConstantImpl<UInt32, UInt32> {};
template <> struct BinaryOperationImpl<UInt32, UInt64, DivideIntegralImpl<UInt32, UInt64>> : DivideIntegralByConstantImpl<UInt32, UInt64> {};

template <> struct BinaryOperationImpl<Int64, Int8, DivideIntegralImpl<Int64, Int8>> : DivideIntegralByConstantImpl<Int64, Int8> {};
template <> struct BinaryOperationImpl<Int64, Int16, DivideIntegralImpl<Int64, Int16>> : DivideIntegralByConstantImpl<Int64, Int16> {};
template <> struct BinaryOperationImpl<Int64, Int32, DivideIntegralImpl<Int64, Int32>> : DivideIntegralByConstantImpl<Int64, Int32> {};
template <> struct BinaryOperationImpl<Int64, Int64, DivideIntegralImpl<Int64, Int64>> : DivideIntegralByConstantImpl<Int64, Int64> {};

template <> struct BinaryOperationImpl<Int32, Int8, DivideIntegralImpl<Int32, Int8>> : DivideIntegralByConstantImpl<Int32, Int8> {};
template <> struct BinaryOperationImpl<Int32, Int16, DivideIntegralImpl<Int32, Int16>> : DivideIntegralByConstantImpl<Int32, Int16> {};
template <> struct BinaryOperationImpl<Int32, Int32, DivideIntegralImpl<Int32, Int32>> : DivideIntegralByConstantImpl<Int32, Int32> {};
template <> struct BinaryOperationImpl<Int32, Int64, DivideIntegralImpl<Int32, Int64>> : DivideIntegralByConstantImpl<Int32, Int64> {};

template <> struct BinaryOperationImpl<Int64, UInt8, DivideIntegralImpl<Int64, UInt8>> : DivideIntegralByConstantImpl<Int64, UInt8> {};
template <> struct BinaryOperationImpl<Int64, UInt16, DivideIntegralImpl<Int64, UInt16>> : DivideIntegralByConstantImpl<Int64, UInt16> {};
template <> struct BinaryOperationImpl<Int64, UInt32, DivideIntegralImpl<Int64, UInt32>> : DivideIntegralByConstantImpl<Int64, UInt32> {};

template <> struct BinaryOperationImpl<Int32, UInt8, DivideIntegralImpl<Int32, UInt8>> : DivideIntegralByConstantImpl<Int32, UInt8> {};
template <> struct BinaryOperationImpl<Int32, UInt16, DivideIntegralImpl<Int32, UInt16>> : DivideIntegralByConstantImpl<Int32, UInt16> {};
}

struct NameIntDiv { static constexpr auto name = "intDiv"; };
using FunctionIntDiv = BinaryArithmeticOverloadResolver<DivideIntegralImpl, NameIntDiv, false>;

REGISTER_FUNCTION(IntDiv)
{
    FunctionDocumentation::Description description = R"(
Performs an integer division of two values `x` by `y`. In other words it
computes the quotient rounded down to the next smallest integer.

The result has the same width as the dividend (the first parameter).

An exception is thrown when dividing by zero, when the quotient does not fit
in the range of the dividend, or when dividing a minimal negative number by minus one.
    )";
    FunctionDocumentation::Syntax syntax = "intDiv(x, y)";
    FunctionDocumentation::Argument argument1 = {"x", "Left hand operand."};
    FunctionDocumentation::Argument argument2 = {"y", "Right hand operand."};
    FunctionDocumentation::Arguments arguments = {argument1, argument2};
    FunctionDocumentation::ReturnedValue returned_value = {"Result of integer division of `x` and `y`"};
    FunctionDocumentation::Example example1 = {"Integer division of two floats", "SELECT intDiv(toFloat64(1), 0.001) AS res, toTypeName(res)", R"(
┌──res─┬─toTypeName(res)─┐
│ 1000 │ Int64           │
└──────┴─────────────────┘
    )"};
    FunctionDocumentation::Example example2 = {
        "Quotient does not fit in the range of the dividend",
        R"(
SELECT
intDiv(1, 0.001) AS res,
toTypeName(res)
        )",
        R"(
Received exception from server (version 23.2.1):
Code: 153. DB::Exception: Received from localhost:9000. DB::Exception:
Cannot perform integer division, because it will produce infinite or too
large number: While processing intDiv(1, 0.001) AS res, toTypeName(res).
(ILLEGAL_DIVISION)
        )"
    };
    FunctionDocumentation::Examples examples = {example1, example2};
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Arithmetic;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionIntDiv>(documentation);
}

struct NameIntDivOrNull { static constexpr auto name = "intDivOrNull"; };
using FunctionIntDivOrNull = BinaryArithmeticOverloadResolver<DivideIntegralOrNullImpl, NameIntDivOrNull, false>;

REGISTER_FUNCTION(IntDivOrNull)
{
    FunctionDocumentation::Description description = R"(
Same as `intDiv` but returns NULL when dividing by zero or when dividing a
minimal negative number by minus one.
    )";
    FunctionDocumentation::Syntax syntax = "intDivOrNull(x, y)";
    FunctionDocumentation::Arguments arguments =
    {
        {"x", "Left hand operand.", {"(U)Int*"}},
        {"y", "Right hand operand.", {"(U)Int*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Result of integer division of `x` and `y`, or NULL."};
    FunctionDocumentation::Examples examples =
    {
        {"Integer division by zero", "SELECT intDivOrNull(1, 0)", "\\N"},
        {"Dividing a minimal negative number by minus 1", "SELECT intDivOrNull(-9223372036854775808, -1)", "\\N"}
    };
    FunctionDocumentation::IntroducedIn introduced_in = {25, 5};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Arithmetic;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionIntDivOrNull>(documentation);
}
}
