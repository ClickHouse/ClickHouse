#pragma once

#include <base/defines.h>
#include <base/extended_types.h>
#include <base/sanitizer_defs.h>
#include <base/types.h>
#include <base/unaligned.h>

#include <algorithm>
#include <bit>
#include <cstring>
#include <type_traits>


/** The multiplication of the values of decimals: of signed integers of 32, 64, 128, 256 and 512 bits.
  *
  * The product of two decimals is the product of their values, and its scale is the sum of the scales. The product
  * of integers of `n` and `m` bits has up to `n + m` bits, so it is calculated exactly whenever the type of the result
  * is that wide, and no check for overflow is needed. When the type of the result is narrower, the overflow is detected
  * exactly, for every width (`common::mulOverflow` does not detect it for the integers wider than 64 bits).
  *
  * There are two implementations:
  * - `multiply` and `loop`, for the types known at compile time and the same scale of the result as of the product.
  *   It is what the multiplication operator needs, and these are the fast ones.
  * - `ScaledMultiplication`, for any widths, with the product multiplied or divided by a power of ten: it is what
  *   `multiplyDecimal` needs for a result of another scale. The product is calculated in full, as wide as it is,
  *   before it is brought to the scale of the result.
  *
  * The integers wider than 64 bits are processed as arrays of 64-bit limbs, the least significant one first.
  */

namespace DB::DecimalMultiplication
{

using Limb = UInt64;
using SignedLimb = Int64;
using DoubleLimb = unsigned __int128;

inline constexpr size_t limb_bits = 64;

/// The number of limbs of an integer type. An integer of 32 bits is extended to one limb.
template <typename T>
inline constexpr size_t limbs_of = sizeof(T) <= sizeof(Limb) ? 1 : sizeof(T) / sizeof(Limb);

template <typename T>
ALWAYS_INLINE inline Limb getLimb(const T & x, size_t i)
{
    if constexpr (sizeof(T) <= sizeof(Limb))
        return static_cast<Limb>(static_cast<SignedLimb>(x));
    else
        return x.items[T::_impl::little(static_cast<unsigned>(i))];
}

template <typename T>
ALWAYS_INLINE inline void setLimb(T & x, size_t i, Limb limb)
{
    x.items[T::_impl::little(static_cast<unsigned>(i))] = limb;
}

/// The absolute value of a signed integer of `size` limbs, as an unsigned integer of the same number of limbs
/// (the absolute value of the minimum fits there). Returns whether the integer is negative.
ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW inline bool toMagnitude(const Limb * x, size_t size, Limb * magnitude)
{
    const Limb mask = static_cast<Limb>(static_cast<SignedLimb>(x[size - 1]) >> (limb_bits - 1));
    Limb carry = mask & 1;
    for (size_t i = 0; i < size; ++i)
    {
        const Limb inverted = x[i] ^ mask;
        magnitude[i] = inverted + carry;
        carry = magnitude[i] < inverted;
    }
    return mask != 0;
}

/// The number of limbs without the leading zero ones.
ALWAYS_INLINE inline size_t significantLimbs(const Limb * x, size_t size)
{
    while (size > 0 && x[size - 1] == 0)
        --size;
    return size;
}

/// The product of two unsigned integers, of `a_size + b_size` limbs. The sizes are not zero.
ALWAYS_INLINE inline void multiplyMagnitudes(const Limb * a, size_t a_size, const Limb * b, size_t b_size, Limb * product)
{
    Limb carry = 0;
    for (size_t i = 0; i < a_size; ++i)
    {
        const DoubleLimb sum = static_cast<DoubleLimb>(a[i]) * b[0] + carry;
        product[i] = static_cast<Limb>(sum);
        carry = static_cast<Limb>(sum >> limb_bits);
    }
    product[a_size] = carry;

    for (size_t j = 1; j < b_size; ++j)
    {
        carry = 0;
        for (size_t i = 0; i < a_size; ++i)
        {
            /// It does not overflow: (2^64 - 1)^2 + 2 * (2^64 - 1) = 2^128 - 1.
            const DoubleLimb sum = static_cast<DoubleLimb>(a[i]) * b[j] + product[i + j] + carry;
            product[i + j] = static_cast<Limb>(sum);
            carry = static_cast<Limb>(sum >> limb_bits);
        }
        product[a_size + j] = carry;
    }
}

/// Whether the number of the given magnitude and sign does not fit into a signed integer of `result_size` limbs.
ALWAYS_INLINE inline bool magnitudeOverflows(const Limb * magnitude, size_t size, bool negative, size_t result_size)
{
    bool overflow = false;
    for (size_t i = result_size; i < size; ++i)
        overflow |= magnitude[i] != 0;

    if (size >= result_size)
    {
        const Limb top = magnitude[result_size - 1];
        if (top >> (limb_bits - 1))
        {
            /// Only the minimum has such a magnitude: 2^(bits - 1).
            bool is_minimum = negative && top == Limb(1) << (limb_bits - 1);
            for (size_t i = 0; i + 1 < result_size; ++i)
                is_minimum &= magnitude[i] == 0;
            overflow |= !is_minimum;
        }
    }

    return overflow;
}

/// Writes the number of the given magnitude and sign as a signed integer of `result_size` limbs
/// (its lower limbs, if it does not fit).
ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW inline void fromMagnitude(
    const Limb * magnitude, size_t size, bool negative, Limb * result, size_t result_size)
{
    const Limb mask = negative ? ~Limb(0) : 0;
    Limb carry = negative;
    for (size_t i = 0; i < result_size; ++i)
    {
        const Limb inverted = (i < size ? magnitude[i] : 0) ^ mask;
        result[i] = inverted + carry;
        carry = result[i] < inverted;
    }
}

/// Whether a signed integer of `size` limbs is a sign-extended integer of `narrow_size` limbs.
template <size_t size, size_t narrow_size>
ALWAYS_INLINE inline bool fitsIntoLimbs(const Limb * x)
{
    const Limb extension = static_cast<Limb>(static_cast<SignedLimb>(x[narrow_size - 1]) >> (limb_bits - 1));
    bool res = true;
    for (size_t i = narrow_size; i < size; ++i)
        res &= x[i] == extension;
    return res;
}

/** The product of signed integers of `a_size` and `b_size` limbs, as a signed integer of `a_size + b_size` limbs.
  * The operands are multiplied as unsigned integers. A negative operand is, as an unsigned integer,
  * two to the power of its width greater, so the other operand, shifted by this width, is subtracted from the product.
  */
template <size_t a_size, size_t b_size>
ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW inline void multiplySigned(const Limb * a, const Limb * b, Limb * product)
{
    multiplyMagnitudes(a, a_size, b, b_size, product);

    const Limb a_is_negative = static_cast<Limb>(static_cast<SignedLimb>(a[a_size - 1]) >> (limb_bits - 1));
    const Limb b_is_negative = static_cast<Limb>(static_cast<SignedLimb>(b[b_size - 1]) >> (limb_bits - 1));

    Limb borrow = 0;
    for (size_t i = 0; i < b_size; ++i)
    {
        const Limb subtrahend = b[i] & a_is_negative;
        const Limb minuend = product[a_size + i];
        const Limb difference = minuend - subtrahend;
        product[a_size + i] = difference - borrow;
        borrow = (minuend < subtrahend) | (difference < borrow);
    }

    borrow = 0;
    for (size_t i = 0; i < a_size; ++i)
    {
        const Limb subtrahend = a[i] & b_is_negative;
        const Limb minuend = product[b_size + i];
        const Limb difference = minuend - subtrahend;
        product[b_size + i] = difference - borrow;
        borrow = (minuend < subtrahend) | (difference < borrow);
    }
}

namespace impl
{

/// Writes a signed integer of `size` limbs as the type `R` of at least two limbs, extending the sign
/// or cutting the upper limbs. Returns whether the limbs that are cut off are not the extension of the sign:
/// then the integer does not fit into `R`.
template <typename R>
ALWAYS_INLINE inline bool storeSigned(const Limb * x, size_t size, R & result)
{
    static constexpr size_t result_size = limbs_of<R>;

    const Limb extension = static_cast<Limb>(static_cast<SignedLimb>(x[std::min(size, result_size) - 1]) >> (limb_bits - 1));
    for (size_t i = 0; i < result_size; ++i)
        setLimb(result, i, i < size ? x[i] : extension);

    bool overflow = false;
    for (size_t i = result_size; i < size; ++i)
        overflow |= x[i] != extension;
    return overflow;
}

/// The product of the values that are not narrow, see `multiply`.
template <typename A, typename B, typename R, bool check_overflow>
ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW inline bool multiplyWideValues(const Limb * a, const Limb * b, R & result)
{
    static constexpr size_t a_size = limbs_of<A>;
    static constexpr size_t b_size = limbs_of<B>;
    static constexpr size_t result_size = limbs_of<R>;
    static constexpr bool can_overflow = sizeof(A) + sizeof(B) > sizeof(R);

    if constexpr (a_size <= 2 && b_size <= 2)
    {
        Limb product[a_size + b_size];
        multiplySigned<a_size, b_size>(a, b, product);
        const bool overflow = storeSigned(product, a_size + b_size, result);
        return can_overflow && check_overflow && overflow;
    }
    else
    {
        /// The wide values are rarely full, and the time of the multiplication is proportional to the product
        /// of the numbers of the limbs. The numbers of the significant limbs are those of the absolute values.
        Limb a_magnitude[a_size];
        Limb b_magnitude[b_size];
        const bool negative = toMagnitude(a, a_size, a_magnitude) != toMagnitude(b, b_size, b_magnitude);

        const size_t a_significant = std::max<size_t>(1, significantLimbs(a_magnitude, a_size));
        const size_t b_significant = std::max<size_t>(1, significantLimbs(b_magnitude, b_size));

        Limb product[a_size + b_size];
        multiplyMagnitudes(a_magnitude, a_significant, b_magnitude, b_significant, product);
        const size_t product_size = a_significant + b_significant;

        Limb result_limbs[result_size];
        fromMagnitude(product, product_size, negative, result_limbs, result_size);
        for (size_t i = 0; i < result_size; ++i)
            setLimb(result, i, result_limbs[i]);

        if constexpr (can_overflow && check_overflow)
            return magnitudeOverflows(product, product_size, negative, result_size);
        else
            return false;
    }
}

/// The operands are passed by value: with pointers to the limbs, the caller would keep the limbs in memory for every call
/// of `multiply`, the ones that end in a short way included.
template <typename A, typename B, typename R, bool check_overflow>
NO_INLINE bool multiplyWideValuesOutOfLine(A a, B b, R & result)
{
    Limb a_limbs[limbs_of<A>];
    Limb b_limbs[limbs_of<B>];
    for (size_t i = 0; i < limbs_of<A>; ++i)
        a_limbs[i] = getLimb(a, i);
    for (size_t i = 0; i < limbs_of<B>; ++i)
        b_limbs[i] = getLimb(b, i);

    return multiplyWideValues<A, B, R, check_overflow>(a_limbs, b_limbs, result);
}

}

/** `result = a * b` for signed integers of the types `A`, `B` and `R`: `Int32`, `Int64`, `Int128`, `Int256`, `Int512`,
  * where `R` is not narrower than `A` and `B`.
  * Returns true if the product does not fit into `R`: it is possible only if `R` is narrower than the sum of the widths
  * of `A` and `B`. Then the result is the product modulo two to the power of the width of `R`.
  * If not `check_overflow`, the overflow is not detected, and false is returned.
  *
  * The values of decimals are small numbers most of the time, whatever the width of the type is, so the wide types
  * have short ways for the values that fit into one and two limbs. If not `inline_wide_values`, the rest is a call
  * of a function: it is for the callers that inline this function in many places and for which such values are rare.
  */
template <typename A, typename B, typename R, bool check_overflow, bool inline_wide_values = true>
ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW inline bool multiply(const A & a, const B & b, R & result)
{
    static_assert(sizeof(A) <= sizeof(R) && sizeof(B) <= sizeof(R));

    static constexpr bool can_overflow = sizeof(A) + sizeof(B) > sizeof(R);

    if constexpr (sizeof(R) <= sizeof(Limb))
    {
        if constexpr (!can_overflow)
        {
            result = static_cast<R>(a) * static_cast<R>(b);
            return false;
        }
        else if constexpr (!check_overflow)
        {
            using Unsigned = std::make_unsigned_t<R>;
            result = static_cast<R>(static_cast<Unsigned>(static_cast<R>(a)) * static_cast<Unsigned>(static_cast<R>(b)));
            return false;
        }
        else if constexpr (sizeof(R) < sizeof(Limb))
        {
            /// The comparison of the wide product with the narrow one is vectorized, unlike the check of the overflow flag.
            const SignedLimb product = static_cast<SignedLimb>(a) * static_cast<SignedLimb>(b);
            result = static_cast<R>(product);
            return product != result;
        }
        else
        {
            return __builtin_mul_overflow(static_cast<R>(a), static_cast<R>(b), &result);
        }
    }
    else
    {
        static constexpr size_t a_size = limbs_of<A>;
        static constexpr size_t b_size = limbs_of<B>;
        static constexpr size_t result_size = limbs_of<R>;

        Limb a_limbs[a_size];
        Limb b_limbs[b_size];
        for (size_t i = 0; i < a_size; ++i)
            a_limbs[i] = getLimb(a, i);
        for (size_t i = 0; i < b_size; ++i)
            b_limbs[i] = getLimb(b, i);

        const bool a_is_limb = fitsIntoLimbs<a_size, 1>(a_limbs);
        const bool b_is_limb = fitsIntoLimbs<b_size, 1>(b_limbs);

        /// The product of two signed limbs fits into two limbs, so it fits into any result here.
        if (likely(a_is_limb && b_is_limb))
        {
            const __int128 product
                = static_cast<__int128>(static_cast<SignedLimb>(a_limbs[0])) * static_cast<SignedLimb>(b_limbs[0]);
            const Limb high = static_cast<Limb>(static_cast<DoubleLimb>(product) >> limb_bits);
            setLimb(result, 0, static_cast<Limb>(product));
            setLimb(result, 1, high);
            const Limb extension = static_cast<Limb>(static_cast<SignedLimb>(high) >> (limb_bits - 1));
            for (size_t i = 2; i < result_size; ++i)
                setLimb(result, i, extension);
            return false;
        }

        if constexpr (a_size <= 2 && b_size <= 2)
        {
            if constexpr (a_size == 2 && b_size == 2)
            {
                /// A value of two limbs and a value of one limb: what a decimal multiplied by an integer is.
                if (a_is_limb || b_is_limb)
                {
                    Limb product[3];
                    multiplySigned<2, 1>(b_is_limb ? a_limbs : b_limbs, b_is_limb ? b_limbs : a_limbs, product);
                    const bool overflow = impl::storeSigned(product, 3, result);
                    return can_overflow && check_overflow && overflow;
                }

                if constexpr (!inline_wide_values)
                    return impl::multiplyWideValuesOutOfLine<A, B, R, check_overflow>(a, b, result);
            }

            /// The product of two limbs by one is short, it is always here.
            return impl::multiplyWideValues<A, B, R, check_overflow>(a_limbs, b_limbs, result);
        }
        else
        {
            static constexpr size_t a_half = std::min<size_t>(a_size, 2);
            static constexpr size_t b_half = std::min<size_t>(b_size, 2);

            /// The values of two limbs in the wider types. Their product fits into four limbs, so into any result here.
            const bool a_is_narrow = fitsIntoLimbs<a_size, a_half>(a_limbs);
            const bool b_is_narrow = fitsIntoLimbs<b_size, b_half>(b_limbs);
            if (likely(a_is_narrow && b_is_narrow))
            {
                Limb product[a_half + b_half];
                multiplySigned<a_half, b_half>(a_limbs, b_limbs, product);
                impl::storeSigned(product, a_half + b_half, result);
                return false;
            }

            if constexpr (inline_wide_values)
                return impl::multiplyWideValues<A, B, R, check_overflow>(a_limbs, b_limbs, result);
            else
                return impl::multiplyWideValuesOutOfLine<A, B, R, check_overflow>(a, b, result);
        }
    }
}

/// The loops have this type, so that they are chosen at run time by the types of the columns.
using Loop = bool (*)(const char * a, const char * b, char * result, size_t size);

/** The loop over arrays of the types `A`, `B` and `R`. If `b_is_constant`, `b` points to a single value.
  * Returns true if some of the products do not fit into `R`, see `multiply`: then the rest of the result is not specified.
  */
template <typename A, typename B, typename R, bool check_overflow, bool b_is_constant>
bool loop(const char * a, const char * b, char * result, size_t size)
{
    const A * a_data = reinterpret_cast<const A *>(a);
    const B * b_data = reinterpret_cast<const B *>(b);
    R * result_data = reinterpret_cast<R *>(result);

    if constexpr (sizeof(R) < sizeof(Limb))
    {
        /// The loop is vectorized, so the overflow is accumulated.
        bool overflow = false;

        if constexpr (b_is_constant)
        {
            const B b_value = *b_data;
            for (size_t i = 0; i < size; ++i)
                overflow |= multiply<A, B, R, check_overflow>(a_data[i], b_value, result_data[i]);
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
                overflow |= multiply<A, B, R, check_overflow>(a_data[i], b_data[i], result_data[i]);
        }

        return overflow;
    }
    else
    {
        /// A branch that is never taken is cheaper than the accumulation of the flag.
        if constexpr (b_is_constant)
        {
            const B b_value = *b_data;
            for (size_t i = 0; i < size; ++i)
            {
                const bool overflow = multiply<A, B, R, check_overflow>(a_data[i], b_value, result_data[i]);
                if (unlikely(overflow))
                    return true;
            }
        }
        else
        {
            for (size_t i = 0; i < size; ++i)
            {
                const bool overflow = multiply<A, B, R, check_overflow>(a_data[i], b_data[i], result_data[i]);
                if (unlikely(overflow))
                    return true;
            }
        }

        return false;
    }
}


/** The multiplication of signed integers of any of the widths, with the product multiplied by a power of ten.
  * If the power is negative, the product is divided, and the quotient is truncated toward zero.
  *
  * The widths and the power are parameters of the object, so the preparation is done once for a column.
  */
class ScaledMultiplication
{
public:
    /// The sizes are in bytes: 4, 8, 16, 32 or 64. The product is multiplied by ten to the power of `scale_shift`.
    /// If `max_digits` is not zero, a result of more decimal digits is an overflow as well.
    ScaledMultiplication(size_t a_size_, size_t b_size_, size_t result_size_, Int32 scale_shift, UInt32 max_digits);

    /// Returns true if the result does not fit: then it is cut to the width of the result,
    /// as the result of `multiply` above is.
    bool multiply(const char * a, const char * b, char * result) const;

    /// The largest power of ten that fits into a limb. Its highest bit is set, so it is a normalized divisor.
    static constexpr Limb chunk = 10'000'000'000'000'000'000ULL;
    static constexpr UInt32 chunk_digits = 19;

    /// The widest operand, the widest product, and the widest product multiplied by a power of ten.
    static constexpr size_t max_operand_limbs = 8;
    static constexpr size_t max_product_limbs = 2 * max_operand_limbs;
    static constexpr size_t max_scaled_limbs = max_product_limbs + max_operand_limbs + 1;

    /// The scales are limited by the precision of the widest decimal.
    static constexpr Int32 max_scale_shift = 153;
    static constexpr Int32 min_scale_shift = -2 * 153;

private:
    size_t a_size;
    size_t b_size;
    size_t result_size;

    /// The product is multiplied by `chunk` this number of times and by `multiplier`, then divided by `chunk` this number of times.
    UInt32 chunks_to_multiply = 0;
    Limb multiplier = 1;
    UInt32 chunks_to_divide = 0;

    /// The magnitude of the result is less than this number, if the number of digits is limited.
    Limb magnitude_bound[max_operand_limbs]{};
    size_t magnitude_bound_size = 0;
};


namespace impl
{

/// The absolute value of a signed integer of `size` bytes in memory. Returns the sign; `magnitude_size` is the number of significant limbs.
ALWAYS_INLINE inline bool loadMagnitude(const char * data, size_t size, Limb * magnitude, size_t & magnitude_size)
{
    Limb limbs[ScaledMultiplication::max_operand_limbs];
    size_t limbs_size = 1;

    if (size == sizeof(Int32))
        limbs[0] = static_cast<Limb>(static_cast<SignedLimb>(unalignedLoad<Int32>(data)));
    else if (size == sizeof(Limb))
        limbs[0] = unalignedLoad<Limb>(data);
    else
    {
        limbs_size = size / sizeof(Limb);
        for (size_t i = 0; i < limbs_size; ++i)
        {
            const size_t index = std::endian::native == std::endian::little ? i : limbs_size - 1 - i;
            limbs[i] = unalignedLoad<Limb>(data + index * sizeof(Limb));
        }
    }

    const bool negative = toMagnitude(limbs, limbs_size, magnitude);
    magnitude_size = significantLimbs(magnitude, limbs_size);
    return negative;
}

/// Multiplies an unsigned integer by a limb in place. Returns the new size.
ALWAYS_INLINE inline size_t multiplyByLimb(Limb * x, size_t size, Limb multiplier)
{
    Limb carry = 0;
    for (size_t i = 0; i < size; ++i)
    {
        const DoubleLimb sum = static_cast<DoubleLimb>(x[i]) * multiplier + carry;
        x[i] = static_cast<Limb>(sum);
        carry = static_cast<Limb>(sum >> limb_bits);
    }

    if (carry)
    {
        x[size] = carry;
        ++size;
    }
    return size;
}

/** The division of two limbs by `chunk` with its reciprocal instead of the division instruction, which is slow
  * for 128 bits (a library call) - the method of Möller and Granlund, "Improved division by invariant integers".
  * `high` is less than `chunk`, so the quotient fits into a limb.
  */
inline constexpr Limb chunk_reciprocal
    = static_cast<Limb>(~DoubleLimb(0) / ScaledMultiplication::chunk - (DoubleLimb(1) << limb_bits));

ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW inline Limb divideByChunk(Limb high, Limb low, Limb & remainder)
{
    static constexpr Limb divisor = ScaledMultiplication::chunk;

    DoubleLimb quotient = static_cast<DoubleLimb>(chunk_reciprocal) * high;
    quotient += (static_cast<DoubleLimb>(high) << limb_bits) | low;

    Limb quotient_high = static_cast<Limb>(quotient >> limb_bits) + 1;
    const Limb quotient_low = static_cast<Limb>(quotient);

    remainder = low - quotient_high * divisor;
    if (remainder > quotient_low)
    {
        --quotient_high;
        remainder += divisor;
    }

    if (unlikely(remainder >= divisor))
    {
        ++quotient_high;
        remainder -= divisor;
    }

    return quotient_high;
}

/// Divides an unsigned integer by `chunk` in place. Returns the new size.
ALWAYS_INLINE inline size_t divideByChunk(Limb * x, size_t size)
{
    Limb remainder = 0;
    for (size_t i = size; i > 0; --i)
        x[i - 1] = divideByChunk(remainder, x[i - 1], remainder);
    return significantLimbs(x, size);
}

}


inline ScaledMultiplication::ScaledMultiplication(size_t a_size_, size_t b_size_, size_t result_size_, Int32 scale_shift, UInt32 max_digits)
    : a_size(a_size_), b_size(b_size_), result_size(result_size_)
{
    static constexpr Limb powers_of_ten[chunk_digits] =
    {
        1ULL, 10ULL, 100ULL, 1000ULL, 10000ULL, 100000ULL, 1000000ULL, 10000000ULL, 100000000ULL, 1000000000ULL,
        10000000000ULL, 100000000000ULL, 1000000000000ULL, 10000000000000ULL, 100000000000000ULL, 1000000000000000ULL,
        10000000000000000ULL, 100000000000000000ULL, 1000000000000000000ULL,
    };

    if (scale_shift >= 0)
    {
        const UInt32 shift = static_cast<UInt32>(scale_shift);
        chunks_to_multiply = shift / chunk_digits;
        multiplier = powers_of_ten[shift % chunk_digits];
    }
    else
    {
        /// The division by a power of ten that is not a power of `chunk`: the dividend is multiplied by what is missing.
        const UInt32 shift = static_cast<UInt32>(-scale_shift);
        chunks_to_divide = (shift + chunk_digits - 1) / chunk_digits;
        multiplier = powers_of_ten[chunks_to_divide * chunk_digits - shift];
    }

    if (max_digits)
    {
        magnitude_bound[0] = 1;
        magnitude_bound_size = 1;
        for (UInt32 i = 0; i < max_digits / chunk_digits; ++i)
            magnitude_bound_size = impl::multiplyByLimb(magnitude_bound, magnitude_bound_size, chunk);
        magnitude_bound_size = impl::multiplyByLimb(magnitude_bound, magnitude_bound_size, powers_of_ten[max_digits % chunk_digits]);
    }
}

inline bool ScaledMultiplication::multiply(const char * a, const char * b, char * result) const
{
    Limb a_magnitude[max_operand_limbs];
    Limb b_magnitude[max_operand_limbs];
    size_t a_limbs = 0;
    size_t b_limbs = 0;

    const bool negative = impl::loadMagnitude(a, a_size, a_magnitude, a_limbs) != impl::loadMagnitude(b, b_size, b_magnitude, b_limbs);

    Limb product[max_scaled_limbs];
    size_t size = 0;

    if (a_limbs && b_limbs)
    {
        multiplyMagnitudes(a_magnitude, a_limbs, b_magnitude, b_limbs, product);
        size = significantLimbs(product, a_limbs + b_limbs);

        for (UInt32 i = 0; i < chunks_to_multiply; ++i)
            size = impl::multiplyByLimb(product, size, chunk);
        if (multiplier != 1)
            size = impl::multiplyByLimb(product, size, multiplier);
        for (UInt32 i = 0; i < chunks_to_divide && size; ++i)
            size = impl::divideByChunk(product, size);
    }

    const size_t result_limbs = result_size <= sizeof(Limb) ? 1 : result_size / sizeof(Limb);

    bool overflow = magnitudeOverflows(product, size, negative, result_limbs);

    if (result_size == sizeof(Int32) && size)
    {
        /// The same as for a limb, but for 32 bits.
        static constexpr Limb min_magnitude = Limb(1) << 31;
        overflow |= size > 1 || product[0] > min_magnitude || (product[0] == min_magnitude && !negative);
    }

    if (magnitude_bound_size && !overflow)
    {
        /// The magnitude must be less than the bound.
        bool less = size < magnitude_bound_size;
        if (size == magnitude_bound_size)
        {
            for (size_t i = size; i > 0; --i)
            {
                if (product[i - 1] != magnitude_bound[i - 1])
                {
                    less = product[i - 1] < magnitude_bound[i - 1];
                    break;
                }
            }
        }
        overflow = !less;
    }

    Limb result_data[max_operand_limbs];
    fromMagnitude(product, size, negative, result_data, result_limbs);

    if (result_size == sizeof(Int32))
        unalignedStore<Int32>(result, static_cast<Int32>(result_data[0]));
    else if (result_size == sizeof(Limb))
        unalignedStore<Limb>(result, result_data[0]);
    else
    {
        for (size_t i = 0; i < result_limbs; ++i)
        {
            const size_t index = std::endian::native == std::endian::little ? i : result_limbs - 1 - i;
            unalignedStore<Limb>(result + index * sizeof(Limb), result_data[i]);
        }
    }

    return overflow;
}

}
