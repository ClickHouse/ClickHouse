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
            /// In the type of the dividend: `q * b` is unsigned for an unsigned `B` at least as wide as a signed `A`.
            const A divisor = static_cast<A>(b);
            libdivide::divider<A, libdivide::BRANCHFULL> divider(divisor);
            if constexpr (sizeof(A) >= 8)
            {
                if (divisor <= static_cast<A>(std::numeric_limits<A32>::max()))
                    vectorConstantInChunks(src, divisor, divider, dst, size);
                else
                    divideRows(src, divisor, divider, dst, 0, size);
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
    using Divider = libdivide::divider<A, libdivide::BRANCHFULL>;
    using A32 = std::conditional_t<std::is_signed_v<A>, Int32, UInt32>;
#if defined(__aarch64__)
    /// clang vectorizes the signed 32-bit divider with a scalar multiplication per value here, the unsigned one with `umull`.
    static constexpr bool divide_magnitudes = std::is_signed_v<A>;
#else
    static constexpr bool divide_magnitudes = false;
#endif
    using Divisor32 = std::conditional_t<divide_magnitudes, UInt32, A32>;
    using Divider32 = libdivide::divider<Divisor32, libdivide::BRANCHFULL>;

    /// `divisor` is positive and fits in `A32`.
    static void vectorConstantInChunks(const A * __restrict src, A divisor, const Divider & divider, ResultType * __restrict dst, size_t size)
    {
        static constexpr size_t chunk_size = 1024; /// 8 KiB: still in L1 when the check has read it.
        static constexpr size_t prefix_size = 16; /// Rejects a chunk of 64-bit values, such as hashes, early.
        static constexpr size_t max_chunks_without_check = 64;

        using UnsignedA = std::make_unsigned_t<A>;
        /// A value fits in `A32` iff this has no bit from `value_bits` up; a negative value is replaced by its complement.
        static constexpr size_t value_bits = std::is_signed_v<A> ? 31 : 32;
        const auto bits_of = [](A value)
        {
            if constexpr (std::is_signed_v<A>)
                return static_cast<UnsignedA>(value ^ (value >> 63));
            else
                return value;
        };

        const Divisor32 divisor32 = static_cast<Divisor32>(divisor);
        const Divider32 divider32(divisor32);
        size_t chunks_without_check = 1;
        for (size_t begin = 0; begin < size;)
        {
            size_t end = std::min(begin + chunk_size, size);
            const size_t prefix_end = std::min(begin + prefix_size, end);
            UnsignedA bits = 0;
            for (size_t i = begin; i < prefix_end; ++i)
                bits |= bits_of(src[i]);
            if ((bits >> value_bits) == 0)
            {
                for (size_t i = prefix_end; i < end; ++i)
                    bits |= bits_of(src[i]);
            }

            if ((bits >> value_bits) == 0)
            {
                divideRowsIn32Bits(src, divisor32, divider32, dst, begin, end);
                chunks_without_check = 1;
            }
            else
            {
                end = begin + std::min(chunks_without_check * chunk_size, size - begin);
                divideRows(src, divisor, divider, dst, begin, end);
                chunks_without_check = std::min(chunks_without_check * 2, max_chunks_without_check);
            }
            begin = end;
        }
    }

    /// The values of `[begin, end)` fit in `A32`. The loop is vectorized.
    static void NO_INLINE NO_SANITIZE_UNDEFINED divideRowsIn32Bits(
        const A * __restrict src, Divisor32 divisor, Divider32 divider, ResultType * __restrict dst, size_t begin, size_t end)
    {
        for (size_t i = begin; i < end; ++i)
        {
            const A32 x = static_cast<A32>(src[i]);
            if constexpr (divide_magnitudes)
            {
                /// The remainder of `x` is the remainder of `|x|` with the sign of `x`.
                const UInt32 sign = static_cast<UInt32>(x >> 31);
                const UInt32 magnitude = (static_cast<UInt32>(x) ^ sign) - sign;
                const UInt32 remainder = magnitude - (magnitude / divider) * divisor;
                dst[i] = static_cast<ResultType>(static_cast<Int32>((remainder ^ sign) - sign));
            }
            else
                dst[i] = static_cast<ResultType>(x - (x / divider) * divisor);
        }
    }

    /// Not vectorized: x86 SIMD has no high half of a 64-bit product, which the divider needs, so the compiler would emit
    /// scalar extract/insert sequences that are slower than this loop.
    static void NO_INLINE NO_SANITIZE_UNDEFINED divideRows(
        const A * __restrict src, A divisor, Divider divider, ResultType * __restrict dst, size_t begin, size_t end)
    {
#pragma clang loop vectorize(disable)
        for (size_t i = begin; i < end; ++i)
            dst[i] = static_cast<ResultType>(src[i] - (src[i] / divider) * divisor);
    }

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

/// Unsigned divisors only: for `lowest(A) % -1` the loop of `modulo` gives 0, where `PositiveModuloImpl::apply` throws.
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
  * and Int64 and Int32 by unsigned numbers; for `positiveModulo`, all four types by unsigned numbers.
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

/// The old signed vector/constant kernels return zero for a divisor of -1,
/// even when the dividend is the signed minimum.
template <typename A, typename B>
requires ((std::is_same_v<A, Int32> || std::is_same_v<A, Int64>)
    && std::is_integral_v<B> && std::is_signed_v<B> && sizeof(B) <= sizeof(Int64))
struct BinaryOperationImpl<A, B, ModuloPre2609Impl<A, B>> : ModuloByConstantImpl<A, B> {};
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

struct NameModuloPre2609 { static constexpr auto name = "moduloPre2609"; };
using FunctionModuloPre2609 = BinaryArithmeticOverloadResolver<ModuloPre2609Impl, NameModuloPre2609, false>;

REGISTER_FUNCTION(ModuloPre2609)
{
    factory.registerFunction<FunctionModuloPre2609>(FunctionDocumentation::INTERNAL_FUNCTION_DOCS);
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
