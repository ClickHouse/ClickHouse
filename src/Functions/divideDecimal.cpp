#include <Functions/FunctionsDecimalArithmetics.h>
#include <Functions/FunctionFactory.h>

#include <algorithm>
#include <bit>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int DECIMAL_OVERFLOW;
    extern const int ILLEGAL_DIVISION;
}

namespace
{

/// The scaled dividend may exceed the result width even when the quotient fits.
/// Multiplying at the input width would discard the upper half. Accumulate all
/// products of 64-bit limbs in a result with twice the input width.
template <size_t bits>
wide::integer<2 * bits, unsigned> multiplyFull(const wide::integer<bits, unsigned> & a, const wide::integer<bits, unsigned> & b)
{
    using Input = wide::integer<bits, unsigned>;
    using Product = wide::integer<2 * bits, unsigned>;
    using DoubleLimb = unsigned __int128;
    constexpr unsigned limbs = Input::_impl::item_count;

    unsigned used = limbs;
    if constexpr (bits > 256)
    {
        while (used > 1 && !b.items[Input::_impl::little(used - 1)])
            --used;
    }

    Product product{};
    for (unsigned i = 0; i < limbs; ++i)
    {
        const DoubleLimb x = a.items[Input::_impl::little(i)];
        if (!x)
            continue;
        DoubleLimb carry = 0;
        for (unsigned j = 0; j < used; ++j)
        {
            auto & limb = product.items[Product::_impl::little(i + j)];
            /// (2^64 - 1)^2 + 2 * (2^64 - 1) = 2^128 - 1, so the carry fits too.
            const DoubleLimb sum = x * b.items[Input::_impl::little(j)] + limb + carry;
            limb = static_cast<UInt64>(sum);
            carry = sum >> 64;
        }
        product.items[Product::_impl::little(i + used)] = static_cast<UInt64>(carry);
    }
    return product;
}

/// A divisor with trailing decimal zeros can keep the division in 128 bits.
/// Cancel 10^k from both the scale factor and the divisor only when division is exact.
class DecimalCancellation
{
    using Native = __int128;

public:
    explicit DecimalCancellation(int shift)
    {
        constexpr int digits = DecimalUtils::max_precision<Decimal128>;
        /// Leave enough room for every signed 64-bit dividend, including its minimum.
        constexpr int spare_digits = digits - std::numeric_limits<Int64>::digits10 - 1;
        if (shift <= spare_digits || shift > 2 * digits)
            return;

        exponent = std::min(shift - spare_digits, digits);
        const int remaining = shift - exponent;
        bound = power(digits - remaining);
        factor = power(remaining);

        const Native divisor = power(exponent);
        mask = (Native(1) << exponent) - 1;
        inverse = invertOdd(divisor >> exponent);
        limit = std::numeric_limits<Native>::max() / divisor;
    }

    /// On success, x / y gives the scaled quotient. Otherwise use wide division.
    [[nodiscard]] bool tryScale(Native & x, Native & y) const
    {
        if (x <= -bound || x >= bound || (y & mask) != 0)
            return false;

        /// The mask checks divisibility by 2^k. Multiply by the inverse of 5^k
        /// modulo 2^128 and keep the low bits. For a candidate q within the limit,
        /// q * 5^k and y / 2^k both fit in signed 128 bits. They are congruent
        /// modulo 2^128, so they must be equal.
        Native quotient = 0;
        (void)__builtin_mul_overflow(y >> exponent, inverse, &quotient);
        if (quotient < -limit || quotient > limit)
            return false;

        x *= factor;
        y = quotient;
        return true;
    }

private:
    static Native power(int exponent)
    {
        return static_cast<Native>(DecimalUtils::scaleMultiplier<Int128>(static_cast<UInt32>(exponent)));
    }

    /// Newton iteration modulo 2^128. Each step doubles the number of correct bits.
    static Native NO_SANITIZE_UNSIGNED_OVERFLOW invertOdd(unsigned __int128 odd)
    {
        unsigned __int128 value = 1;
        for (int bits = 1; bits < 128; bits *= 2)
            value *= 2 - odd * value;
        return static_cast<Native>(value);
    }

    int exponent = 0;
    Native bound = 0;
    Native factor = 0;
    Native mask = 0;
    Native inverse = 0;
    Native limit = 0;
};

/// For stored integers x and y, truncate x * 10^shift / y toward zero.
/// The shift is the divisor scale plus the result scale minus the dividend scale.
/// For a negative shift, we can truncate x / 10^(-shift) before dividing by y.
/// For a positive shift, |x| < 10^(precision - shift) guarantees that both
/// the scaled dividend and the quotient fit in the result precision.
template <typename ResultDecimal>
struct DecimalDivider
{
    using Wide = typename ResultDecimal::NativeType;
    using Unsigned = make_unsigned_t<Wide>;
    static constexpr int precision = DecimalUtils::max_precision<ResultDecimal>;

    using Native = __int128;
    static constexpr int narrow_precision = DecimalUtils::max_precision<Decimal128>;

    const int shift;
    const Wide factor;
    const Wide wide_bound;
    const Native narrow_bound;
    const Unsigned excess_factor;
    const DecimalCancellation cancellation;

    /// A zero bound disables the corresponding fast path.
    template <typename T>
    static T dividendBound(int digits, int shift)
    {
        if (shift < 0 || shift > digits)
            return 0;
        return DecimalUtils::scaleMultiplier<T>(static_cast<UInt32>(digits - shift));
    }

    explicit DecimalDivider(int shift_)
        : shift(shift_)
        , factor(DecimalUtils::scaleMultiplier<Wide>(static_cast<UInt32>(std::min(std::abs(shift), precision))))
        , wide_bound(dividendBound<Wide>(precision, shift))
        , narrow_bound(static_cast<Native>(dividendBound<Int128>(narrow_precision, shift)))
        , excess_factor(static_cast<Unsigned>(DecimalUtils::scaleMultiplier<Wide>(static_cast<UInt32>(std::max(0, shift - precision)))))
        , cancellation(shift)
    {
    }

    static ResultDecimal divideNarrow(Native scaled, Native y)
    {
        /// Widen before dividing the minimum signed 64-bit value by -1.
        if (scaled == static_cast<Int64>(scaled) && y == static_cast<Int64>(y) && scaled != std::numeric_limits<Int64>::min())
            return ResultDecimal(static_cast<Int64>(scaled) / static_cast<Int64>(y));
        return ResultDecimal(static_cast<Wide>(std::bit_cast<Int128>(scaled / y)));
    }

    template <typename A, typename B>
    ResultDecimal operator()(const A & a, const B & b) const
    {
        if (unlikely(b.value == 0))
            throw Exception(ErrorCodes::ILLEGAL_DIVISION, "Division by zero");
        if (a.value == 0)
            return ResultDecimal(0);

        if constexpr (sizeof(A) <= sizeof(Native) && sizeof(B) <= sizeof(Native))
        {
            Native x = static_cast<Native>(a.value);
            Native y = static_cast<Native>(b.value);
            if (shift < 0)
                return divideNarrow(x / static_cast<Native>(factor), y);
            if (x > -narrow_bound && x < narrow_bound)
                return divideNarrow(x * static_cast<Native>(factor), y);
            if (cancellation.tryScale(x, y))
                return divideNarrow(x, y);
        }

        const Wide numerator = static_cast<Wide>(a.value);
        const Wide divisor = static_cast<Wide>(b.value);

        if (shift < 0)
            return ResultDecimal(numerator / factor / divisor);

        if constexpr (std::is_same_v<Wide, Int256>)
        {
            if (numerator > -wide_bound && numerator < wide_bound)
                return ResultDecimal(numerator * factor / divisor);
        }

        return divideWide(numerator, divisor);
    }

    [[nodiscard]] NO_INLINE ResultDecimal divideWide(const Wide & numerator, const Wide & divisor) const
    {
        auto x = DecimalOpHelpers::magnitude<Wide>(numerator);
        const auto y = DecimalOpHelpers::magnitude<Wide>(divisor);

        /// The shift can reach twice the result precision. Split off the excess
        /// power of ten first. If x * 10^(shift - precision) >= y, the quotient
        /// reaches 10^precision. Otherwise the first product fits in the width of y.
        if (shift > precision)
        {
            const auto high = multiplyFull(x, excess_factor);
            if (high >= y)
                overflow();
            x = static_cast<Unsigned>(high);
        }

        const auto product = multiplyFull(x, static_cast<Unsigned>(factor));
        if constexpr (std::is_same_v<Wide, Int512>)
        {
            /// For 512 bits, the limb product is faster than the generic shift-and-add
            /// multiplication. Use a single-width division when the product fits.
            if (x < static_cast<Unsigned>(wide_bound))
            {
                const auto result = static_cast<Wide>(product) / divisor;
                return ResultDecimal(numerator < 0 ? -result : result);
            }
        }

        const auto quotient = product / static_cast<decltype(product)>(y);
        if (quotient >= static_cast<Unsigned>(DecimalUtils::scaleMultiplier<Wide>(precision)))
            overflow();

        const auto result = static_cast<Wide>(quotient);
        return ResultDecimal((numerator < 0) != (divisor < 0) ? -result : result);
    }

    [[noreturn]] static void overflow()
    {
        throw Exception(ErrorCodes::DECIMAL_OVERFLOW, "Numeric overflow: result bigger that {}", TypeName<ResultDecimal>);
    }
};

struct DivideDecimalsImpl
{
    static constexpr auto name = "divideDecimal";
    static constexpr bool suitable_for_short_circuit = true;
    static constexpr bool valid_on_default_arguments = false;

    template <typename ResultDecimal>
    static auto prepare(UInt16 scale_a, UInt16 scale_b, UInt16 result_scale)
    {
        const int shift = scale_b + result_scale - scale_a;
        return DecimalDivider<ResultDecimal>(shift);
    }
};

}

REGISTER_FUNCTION(DivideDecimals)
{
    FunctionDocumentation::Description description = R"(
Performs division on two decimals. Result value will be of type [Decimal256](/reference/data-types/decimal), or of type [Decimal512](/reference/data-types/decimal) if one of the arguments is a `Decimal512`.
Result scale can be explicitly specified by `result_scale` argument (const Integer in range `[0, 76]`, or `[0, 153]` for a `Decimal512` result). If not specified, the result scale is the max scale of given arguments.

The function truncates the result toward zero at the requested scale.
    )";
    FunctionDocumentation::Syntax syntax = "divideDecimal(x, y[, result_scale])";
    FunctionDocumentation::Argument argument1 = {"x", "First value: [Decimal](/reference/data-types/decimal)."};
    FunctionDocumentation::Argument argument2 =   {"y", "Second value: [Decimal](/reference/data-types/decimal)."};
    FunctionDocumentation::Argument argument3 = {"result_scale", "Scale of result. Type [Int/UInt](/reference/data-types/int-uint)."};
    FunctionDocumentation::Arguments arguments = {argument1, argument2, argument3};
    FunctionDocumentation::ReturnedValue returned_value = {"The result of division with given scale.", {"Decimal256", "Decimal512"}};
    FunctionDocumentation::Example example1 = {"Example 1", "SELECT divideDecimal(toDecimal256(-12, 0), toDecimal32(2.1, 1), 10)", R"(
┌─divideDecimal(toDecimal256(-12, 0), toDecimal32(2.1, 1), 10)─┐
│                                                -5.7142857142 │
└──────────────────────────────────────────────────────────────┘
    )"};
    FunctionDocumentation::Example example2 = {"Example 2",
    R"(
SELECT toDecimal64(-12, 1) / toDecimal32(2.1, 1);
SELECT toDecimal64(-12, 1) as a, toDecimal32(2.1, 1) as b, divideDecimal(a, b, 1), divideDecimal(a, b, 5);
    )",
    R"(
┌─divide(toDecimal64(-12, 1), toDecimal32(2.1, 1))─┐
│                                             -5.7 │
└──────────────────────────────────────────────────┘
┌───a─┬───b─┬─divideDecimal(a, b, 1)─┬─divideDecimal(a, b, 5)─┐
│ -12 │ 2.1 │                   -5.7 │               -5.71428 │
└─────┴─────┴────────────────────────┴────────────────────────┘
    )"};
    FunctionDocumentation::Examples examples = {example1, example2};
    FunctionDocumentation::IntroducedIn introduced_in = {22, 12};
    FunctionDocumentation::Category category = FunctionDocumentation::Category::Arithmetic;
    FunctionDocumentation documentation = {description, syntax, arguments, {}, returned_value, examples, introduced_in, category};
    factory.registerFunction<FunctionsDecimalArithmetics<DivideDecimalsImpl>>(documentation);
}

}
