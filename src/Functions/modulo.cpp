#include <Functions/FunctionFactory.h>
#include <Functions/FunctionBinaryArithmetic.h>

#include <libdivide-config.h>
#include <libdivide.h>

#include <optional>


namespace DB
{
namespace ErrorCodes
{
    extern const int ILLEGAL_DIVISION;
}

namespace
{

/// Optimizations for integer modulo by a constant.

template <typename A, typename B>
struct ModuloByConstantImpl
    : BinaryOperation<A, B, ModuloImpl<A, B>>
{
    using Op = ModuloImpl<A, B>;
    using ResultType = typename Op::ResultType;
    static const constexpr bool allow_fixed_string = false;
    static const constexpr bool allow_string_integer = false;

    /// An integer literal is unsigned, so `x % 7` of an `Int32` or `Int64` column is such a pair.
    static constexpr bool signed_by_unsigned = is_signed_v<A> && !is_signed_v<B>;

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

    static void NO_INLINE NO_SANITIZE_UNDEFINED vectorConstant(const A * __restrict src, B b, ResultType * __restrict dst, size_t size)
    {
        /// Modulo with too small divisor.
        if (b == 1) [[unlikely]]
        {
            for (size_t i = 0; i < size; ++i)
                dst[i] = 0;
            return;
        }
        else
        {
            if constexpr (std::is_signed_v<B>)
            {
                if (b == -1) [[unlikely]]
                {
                    for (size_t i = 0; i < size; ++i)
                        dst[i] = 0;
                    return;
                }
            }
        }

        /// Modulo with too large divisor.
        constexpr auto max_divisor = []
        {
            /// `|lowest(A)|` is not too large: it is a power of two, and the loop below gives 0 for `lowest(A)`.
            if constexpr (signed_by_unsigned)
                return static_cast<make_unsigned_t<A>>(std::numeric_limits<A>::max()) + 1U;
            else
                return std::numeric_limits<A>::max();
        }();
        if (b > max_divisor) [[unlikely]]
        {
            for (size_t i = 0; i < size; ++i)
                dst[i] = static_cast<ResultType>(src[i]);
            return;
        }
        else
        {
            if constexpr (std::is_signed_v<A> && std::is_signed_v<B>)
            {
                if (b < std::numeric_limits<A>::lowest()) [[unlikely]]
                {
                    for (size_t i = 0; i < size; ++i)
                        dst[i] = static_cast<ResultType>(src[i]);
                    return;
                }
            }
        }

        if (static_cast<A>(b) == 0) [[unlikely]]
            throw Exception(ErrorCodes::ILLEGAL_DIVISION, "Division by zero");

        /// The minimum signed divisor cannot be negated, so use the generic modulo implementation.
        if constexpr (std::is_signed_v<B>)
        {
            if (b == std::numeric_limits<B>::lowest()) [[unlikely]]
            {
                for (size_t i = 0; i < size; ++i)
                    dst[i] = Op::template apply<ResultType>(src[i], b);
                return;
            }
        }

        /// Modulo of division by negative number is the same as the positive number.
        if (b < 0)
            b = static_cast<B>(-b);

        if (b & (b - 1))
        {
            /// BRANCHFULL: the per-iteration algorithm-type branch is
            /// perfectly predicted (loop-invariant) and lets most divisors
            /// take the fast `mullhi >> shift` path (2 ops vs BRANCHFREE's
            /// unconditional 5 ops).  The compiler auto-vectorizes each
            /// path independently (via vpmuludq on x86, NEON on ARM).
            /// For 64-bit types, suppress auto-vectorization: there is no
            /// vpmuludq for 64-bit, so the compiler emits scalar
            /// extract/insert sequences that are slower than the scalar loop.
            /// In the type of the dividend: `q * b` is unsigned for an unsigned `B` at least as wide as a signed `A`.
            const A divisor = static_cast<A>(b);
            libdivide::divider<A, libdivide::BRANCHFULL> divider(divisor);
            if constexpr (sizeof(A) >= 8)
            {
#pragma clang loop vectorize(disable)
                for (size_t i = 0; i < size; ++i)
                    dst[i] = static_cast<ResultType>(src[i] - (src[i] / divider) * divisor);
            }
            else
            {
                for (size_t i = 0; i < size; ++i)
                    dst[i] = static_cast<ResultType>(src[i] - (src[i] / divider) * divisor);
            }
        }
        else
        {
            /// Power-of-two: a single AND is cheaper than libdivide's multiply-shift
            auto mask = b - 1;
            for (size_t i = 0; i < size; ++i)
            {
                A a = src[i];
                ResultType r = static_cast<ResultType>(a & mask);
                if constexpr (std::is_signed_v<A> && std::is_signed_v<ResultType>)
                {
                    /// Sign-extend the result to match the behavior of %, to make the const and non-const
                    /// versions of the modulo function behave the same way.
                    ResultType sign_ext = static_cast<ResultType>(-static_cast<ResultType>((a < 0) & (r != 0)));
                    r |= sign_ext & ~static_cast<ResultType>(mask);
                }
                dst[i] = r;
            }
        }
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

template <typename A, typename B>
struct ModuloLegacyByConstantImpl : ModuloByConstantImpl<A, B>
{
    using Op = ModuloLegacyImpl<A, B>;
};

/// `positiveModulo` by an unsigned constant: the remainder of `ModuloByConstantImpl`, plus `b` if it is negative, as in
/// `PositiveModuloImpl::apply`. Not for a signed divisor: the loop of `modulo` gives 0 for `lowest(A) % -1`, where `apply` throws.
template <typename A, typename B>
struct PositiveModuloByConstantImpl : BinaryOperation<A, B, PositiveModuloImpl<A, B>>
{
    static_assert(!is_signed_v<B>);

    using Op = PositiveModuloImpl<A, B>;
    using Modulo = ModuloByConstantImpl<A, B>;
    using ResultType = typename Op::ResultType;
    using RemainderType = typename Modulo::ResultType;
    static const constexpr bool allow_fixed_string = false;
    static const constexpr bool allow_string_integer = false;

    template <OpCase op_case>
    static void NO_INLINE process(const A * __restrict a, const B * __restrict b, ResultType * __restrict c, size_t size, std::optional<NullMapView> right_nullmap)
    {
        if constexpr (op_case == OpCase::RightConstant)
        {
            if (right_nullmap && (*right_nullmap)[0])
                return;
            /// As in the generic loop, a zero divisor fails for a row, not for an empty column.
            if (size)
                vectorConstant(a, *b, c, size);
        }
        else
        {
            BinaryOperation<A, B, Op>::template process<op_case>(a, b, c, size, right_nullmap);
        }
    }

    static ResultType process(A a, B b) { return Op::template apply<ResultType>(a, b); }

    static void NO_INLINE NO_SANITIZE_UNDEFINED vectorConstant(const A * __restrict src, B b, ResultType * __restrict dst, size_t size)
    {
        if constexpr (!is_signed_v<A>)
        {
            static_assert(std::is_same_v<ResultType, RemainderType>);
            Modulo::vectorConstant(src, b, dst, size);
        }
        else
        {
            /// In chunks: for an array argument `size` is the number of all its elements.
            static constexpr size_t max_chunk_size = 4096;
            PODArray<RemainderType> remainders(std::min(size, max_chunk_size));

            /// Unsigned addition, as in `PositiveModuloImpl::apply`: `b` may not fit `RemainderType`, the sum is in `[0, b)`.
            using UnsignedRemainder = make_unsigned_t<RemainderType>;
            const auto unsigned_b = static_cast<UnsignedRemainder>(b);
            for (size_t begin = 0; begin < size; begin += max_chunk_size)
            {
                const size_t chunk_size = std::min(max_chunk_size, size - begin);
                Modulo::vectorConstant(src + begin, b, remainders.data(), chunk_size);
                for (size_t i = 0; i < chunk_size; ++i)
                {
                    RemainderType r = remainders[i];
                    dst[begin + i] = static_cast<ResultType>(static_cast<UnsignedRemainder>(r) + (r < 0 ? unsigned_b : UnsignedRemainder(0)));
                }
            }
        }
    }
};

}

/** Specializations are specified for dividing numbers of the type UInt64, UInt32, Int64 and Int32 by the numbers of the same sign,
  * and Int64 and Int32 by unsigned numbers (an integer literal is unsigned: `x % 7`).
  * For `positiveModulo`, they are specified for UInt64, UInt32, Int64 and Int32 by unsigned numbers.
  * Can be expanded to all possible combinations, but more code is needed.
  */

namespace impl_
{
template <> struct BinaryOperationImpl<UInt64, UInt8, ModuloImpl<UInt64, UInt8>> : ModuloByConstantImpl<UInt64, UInt8> {};
template <> struct BinaryOperationImpl<UInt64, UInt16, ModuloImpl<UInt64, UInt16>> : ModuloByConstantImpl<UInt64, UInt16> {};
template <> struct BinaryOperationImpl<UInt64, UInt32, ModuloImpl<UInt64, UInt32>> : ModuloByConstantImpl<UInt64, UInt32> {};
template <> struct BinaryOperationImpl<UInt64, UInt64, ModuloImpl<UInt64, UInt64>> : ModuloByConstantImpl<UInt64, UInt64> {};

template <> struct BinaryOperationImpl<UInt32, UInt8, ModuloImpl<UInt32, UInt8>> : ModuloByConstantImpl<UInt32, UInt8> {};
template <> struct BinaryOperationImpl<UInt32, UInt16, ModuloImpl<UInt32, UInt16>> : ModuloByConstantImpl<UInt32, UInt16> {};
template <> struct BinaryOperationImpl<UInt32, UInt32, ModuloImpl<UInt32, UInt32>> : ModuloByConstantImpl<UInt32, UInt32> {};
template <> struct BinaryOperationImpl<UInt32, UInt64, ModuloImpl<UInt32, UInt64>> : ModuloByConstantImpl<UInt32, UInt64> {};

template <> struct BinaryOperationImpl<Int64, Int8, ModuloImpl<Int64, Int8>> : ModuloByConstantImpl<Int64, Int8> {};
template <> struct BinaryOperationImpl<Int64, Int16, ModuloImpl<Int64, Int16>> : ModuloByConstantImpl<Int64, Int16> {};
template <> struct BinaryOperationImpl<Int64, Int32, ModuloImpl<Int64, Int32>> : ModuloByConstantImpl<Int64, Int32> {};
template <> struct BinaryOperationImpl<Int64, Int64, ModuloImpl<Int64, Int64>> : ModuloByConstantImpl<Int64, Int64> {};

template <> struct BinaryOperationImpl<Int32, Int8, ModuloImpl<Int32, Int8>> : ModuloByConstantImpl<Int32, Int8> {};
template <> struct BinaryOperationImpl<Int32, Int16, ModuloImpl<Int32, Int16>> : ModuloByConstantImpl<Int32, Int16> {};
template <> struct BinaryOperationImpl<Int32, Int32, ModuloImpl<Int32, Int32>> : ModuloByConstantImpl<Int32, Int32> {};
template <> struct BinaryOperationImpl<Int32, Int64, ModuloImpl<Int32, Int64>> : ModuloByConstantImpl<Int32, Int64> {};

template <> struct BinaryOperationImpl<Int64, UInt8, ModuloImpl<Int64, UInt8>> : ModuloByConstantImpl<Int64, UInt8> {};
template <> struct BinaryOperationImpl<Int64, UInt16, ModuloImpl<Int64, UInt16>> : ModuloByConstantImpl<Int64, UInt16> {};
template <> struct BinaryOperationImpl<Int64, UInt32, ModuloImpl<Int64, UInt32>> : ModuloByConstantImpl<Int64, UInt32> {};
template <> struct BinaryOperationImpl<Int64, UInt64, ModuloImpl<Int64, UInt64>> : ModuloByConstantImpl<Int64, UInt64> {};

template <> struct BinaryOperationImpl<Int32, UInt8, ModuloImpl<Int32, UInt8>> : ModuloByConstantImpl<Int32, UInt8> {};
template <> struct BinaryOperationImpl<Int32, UInt16, ModuloImpl<Int32, UInt16>> : ModuloByConstantImpl<Int32, UInt16> {};
template <> struct BinaryOperationImpl<Int32, UInt32, ModuloImpl<Int32, UInt32>> : ModuloByConstantImpl<Int32, UInt32> {};
template <> struct BinaryOperationImpl<Int32, UInt64, ModuloImpl<Int32, UInt64>> : ModuloByConstantImpl<Int32, UInt64> {};

template <> struct BinaryOperationImpl<UInt64, UInt8, PositiveModuloImpl<UInt64, UInt8>> : PositiveModuloByConstantImpl<UInt64, UInt8> {};
template <> struct BinaryOperationImpl<UInt64, UInt16, PositiveModuloImpl<UInt64, UInt16>> : PositiveModuloByConstantImpl<UInt64, UInt16> {};
template <> struct BinaryOperationImpl<UInt64, UInt32, PositiveModuloImpl<UInt64, UInt32>> : PositiveModuloByConstantImpl<UInt64, UInt32> {};
template <> struct BinaryOperationImpl<UInt64, UInt64, PositiveModuloImpl<UInt64, UInt64>> : PositiveModuloByConstantImpl<UInt64, UInt64> {};

template <> struct BinaryOperationImpl<UInt32, UInt8, PositiveModuloImpl<UInt32, UInt8>> : PositiveModuloByConstantImpl<UInt32, UInt8> {};
template <> struct BinaryOperationImpl<UInt32, UInt16, PositiveModuloImpl<UInt32, UInt16>> : PositiveModuloByConstantImpl<UInt32, UInt16> {};
template <> struct BinaryOperationImpl<UInt32, UInt32, PositiveModuloImpl<UInt32, UInt32>> : PositiveModuloByConstantImpl<UInt32, UInt32> {};
template <> struct BinaryOperationImpl<UInt32, UInt64, PositiveModuloImpl<UInt32, UInt64>> : PositiveModuloByConstantImpl<UInt32, UInt64> {};

template <> struct BinaryOperationImpl<Int64, UInt8, PositiveModuloImpl<Int64, UInt8>> : PositiveModuloByConstantImpl<Int64, UInt8> {};
template <> struct BinaryOperationImpl<Int64, UInt16, PositiveModuloImpl<Int64, UInt16>> : PositiveModuloByConstantImpl<Int64, UInt16> {};
template <> struct BinaryOperationImpl<Int64, UInt32, PositiveModuloImpl<Int64, UInt32>> : PositiveModuloByConstantImpl<Int64, UInt32> {};
template <> struct BinaryOperationImpl<Int64, UInt64, PositiveModuloImpl<Int64, UInt64>> : PositiveModuloByConstantImpl<Int64, UInt64> {};

template <> struct BinaryOperationImpl<Int32, UInt8, PositiveModuloImpl<Int32, UInt8>> : PositiveModuloByConstantImpl<Int32, UInt8> {};
template <> struct BinaryOperationImpl<Int32, UInt16, PositiveModuloImpl<Int32, UInt16>> : PositiveModuloByConstantImpl<Int32, UInt16> {};
template <> struct BinaryOperationImpl<Int32, UInt32, PositiveModuloImpl<Int32, UInt32>> : PositiveModuloByConstantImpl<Int32, UInt32> {};
template <> struct BinaryOperationImpl<Int32, UInt64, PositiveModuloImpl<Int32, UInt64>> : PositiveModuloByConstantImpl<Int32, UInt64> {};
}

struct NameModulo { static constexpr auto name = "modulo"; };
using FunctionModulo = BinaryArithmeticOverloadResolver<ModuloImpl, NameModulo, false>;

REGISTER_FUNCTION(Modulo)
{
    FunctionDocumentation::Description description = R"(
Calculates the remainder of the division of two values a by b.

The result type is an integer if both inputs are integers. If one of the
inputs is a floating-point number, the result type is Float64.

The remainder is computed like in C++. Truncated division is used for
negative numbers.

An exception is thrown when dividing by zero or when dividing a minimal
negative number by minus one.
    )";
    FunctionDocumentation::Syntax syntax = "modulo(a, b)";
    FunctionDocumentation::Argument argument1 = {"a", "The dividend"};
    FunctionDocumentation::Argument argument2 = {"b", "The divisor (modulus)"};
    FunctionDocumentation::Arguments arguments = {argument1, argument2};
    FunctionDocumentation::ReturnedValue returned_value = {"The remainder of a % b"};
    FunctionDocumentation::Example example1 = {"Usage example", "SELECT modulo(5, 2)", "1"};
    FunctionDocumentation::Examples examples = {example1};
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Arithmetic;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
    factory.registerFunction<FunctionModulo>(documentation);
    factory.registerAlias("mod", "modulo", FunctionFactory::Case::Insensitive);
}

struct NameModuloLegacy { static constexpr auto name = "moduloLegacy"; };
using FunctionModuloLegacy = BinaryArithmeticOverloadResolver<ModuloLegacyImpl, NameModuloLegacy, false>;

REGISTER_FUNCTION(ModuloLegacy)
{
    FunctionDocumentation::Description description = R"(
Calculates the remainder of a division. This is the legacy modulo implementation that uses the C++ `%` operator, which may produce negative results for negative arguments. This function exists for backward compatibility with old table partitioning logic. Use `modulo` or `positiveModulo` for standard behavior.
    )";
    FunctionDocumentation::Syntax syntax = "moduloLegacy(a, b)";
    FunctionDocumentation::Arguments arguments = {
        {"a", "The dividend.", {"(U)Int*", "Float*"}},
        {"b", "The divisor.", {"(U)Int*", "Float*"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {"Returns the remainder of the division.", {"(U)Int*", "Float*"}};
    FunctionDocumentation::Examples examples = {{"Basic usage", "SELECT moduloLegacy(10, 3)", "1"}};
    FunctionDocumentation::IntroducedIn introduced_in = {1, 1};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Arithmetic;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};

    factory.registerFunction<FunctionModuloLegacy>(documentation);
}

struct NamePositiveModulo
{
    static constexpr auto name = "positiveModulo";
};
using FunctionPositiveModulo = BinaryArithmeticOverloadResolver<PositiveModuloImpl, NamePositiveModulo, false>;

REGISTER_FUNCTION(PositiveModulo)
{
    FunctionDocumentation::Description description = R"(
Calculates the remainder when dividing `x` by `y`. Similar to function
`modulo` except that `positiveModulo` always return non-negative number.
    )";
    FunctionDocumentation::Syntax syntax = "positiveModulo(x, y)";
    FunctionDocumentation::Arguments arguments = {
        {"x", "The dividend.", {"(U)Int*", "Float*", "Decimal"}},
        {"y", "The divisor (modulus).", {"(U)Int*", "Float*", "Decimal"}}
    };
    FunctionDocumentation::ReturnedValue returned_value = {R"(
Returns the difference between `x` and the nearest integer not greater than
`x` divisible by `y`.
    )"};
    FunctionDocumentation::Examples example = {{"Usage example", "SELECT positiveModulo(-1, 10)", "9"}};
    FunctionDocumentation::IntroducedIn introduced_in = {22, 11};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Arithmetic;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, example, introduced_in, category};

    factory.registerFunction<FunctionPositiveModulo>(documentation,
        FunctionFactory::Case::Insensitive);

    factory.registerAlias("positive_modulo", "positiveModulo", FunctionFactory::Case::Insensitive);
    /// Compatibility with Spark:
    factory.registerAlias("pmod", "positiveModulo", FunctionFactory::Case::Insensitive);
}

}
