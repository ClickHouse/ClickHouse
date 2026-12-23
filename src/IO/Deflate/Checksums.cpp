#include <IO/Deflate/Checksums.h>

#include <IO/Deflate/CPUFeatures.h>
#include <IO/Deflate/ChecksumKernels.h>

#include <base/crc32c.h>
#include <base/defines.h>
#include <base/simd.h>
#include <base/unaligned.h>

#include <algorithm>
#include <array>
#include <cstddef>
#include <limits>
#include <type_traits>
#include <vector>

#if CH_SIMD_ARM
#    include <arm_neon.h>
#    if defined(__ARM_FEATURE_CRC32)
#        include <arm_acle.h>
#    endif
#endif

#if defined(__x86_64__)
#    include <immintrin.h>
#endif


namespace DB::Deflate
{

namespace
{

/** CRC-32 is the remainder of the division of the message, taken as a polynomial over GF(2), by the generator polynomial
  *   P(x) = x^32 + x^26 + x^23 + x^22 + x^16 + x^12 + x^11 + x^10 + x^8 + x^7 + x^5 + x^4 + x^2 + x + 1.
  * The variant of zlib is "reflected": the first bit of the message is the least significant bit of its first byte,
  * and it is the coefficient of the highest power of x. So a polynomial of a degree below 32 is kept in a 32-bit word
  * with the coefficient of x^i in the bit (31 - i): 0x80000000 is 1, and 0x00000001 is x^31.
  *
  * The register of the checksum (the bitwise negation of what `crc32` takes and returns) after a message M of n bits
  * is (M(x) * x^32 + c(x) * x^n) mod P, where c is the register before the message. The code below works with registers.
  *
  * CRC32C (`crc32c`) is the same with the polynomial of Castagnoli, P(x) = x^32 + x^28 + x^27 + x^26 + x^25 + x^23
  * + x^22 + x^20 + x^19 + x^18 + x^14 + x^13 + x^11 + x^10 + x^9 + x^8 + x^6 + 1, so the code is a template with
  * the parameters of the polynomial. The CRC32 extension of AArch64 has instructions for both polynomials,
  * and SSE 4.2 has them for CRC32C only.
  */

/// The parameters of a CRC: the generator polynomial without its x^32 term, and the multiplicative order of x modulo
/// the polynomial, which gives the negative powers of x: x^(-n) = x^(ORDER - n).
struct CRC32IEEE
{
    static constexpr UInt32 POLYNOMIAL = 0xEDB88320;
    static constexpr UInt64 ORDER = 0xFFFFFFFF;
};

/// The polynomial of CRC32C is x + 1 times a primitive polynomial of degree 31, so the order of x is 2^31 - 1.
struct CRC32C
{
    static constexpr UInt32 POLYNOMIAL = CRC32C_POLYNOMIAL;
    static constexpr UInt64 ORDER = 0x7FFFFFFF;
};

/// a(x) * b(x) mod P(x).
template <typename C>
constexpr UInt32 multiplyModP(UInt32 a, UInt32 b)
{
    UInt32 product = 0;
    /// Go over the terms of `a` from x^0 to x^31, while `b` is multiplied by x at every step.
    for (UInt32 term = 0x80000000; term; term >>= 1)
    {
        if (a & term)
            product ^= b;
        b = (b >> 1) ^ ((b & 1) ? C::POLYNOMIAL : 0);
    }
    return product;
}

/// x^n mod P(x).
template <typename C>
constexpr UInt32 xPowModP(UInt64 n)
{
    UInt32 result = 0x80000000;
    UInt32 power = 0x40000000; /// x^1, x^2, x^4, ...
    for (; n; n >>= 1)
    {
        if (n & 1)
            result = multiplyModP<C>(result, power);
        power = multiplyModP<C>(power, power);
    }
    return result;
}

/// The orders: for CRC-32, it divides 2^32 - 1, which is what lets `crc32Combine` reduce the exponents.
/// For CRC32C, 2^31 - 1 is a prime number, so it is exactly the order.
static_assert(xPowModP<CRC32IEEE>(CRC32IEEE::ORDER) == 0x80000000);
static_assert(xPowModP<CRC32C>(CRC32C::ORDER) == 0x80000000);


/** The portable implementation, "slicing-by-8" (the technique from Intel's paper "A Systematic Approach to Building High
  * Performance, Software-based, CRC Generators" by Kounavis and Berry, also used in zlib): eight bytes are consumed
  * with eight independent table lookups instead of a chain of eight dependent ones. The tables are in `base/crc32c.h`.
  */

/// The checksum of "123456789" is the customary check value of each algorithm.
template <typename C>
constexpr UInt32 checkValue()
{
    UInt32 crc = 0xFFFFFFFF;
    for (const char c : {'1', '2', '3', '4', '5', '6', '7', '8', '9'})
        crc = (crc >> 8) ^ CRC32_SLICING_TABLES<C::POLYNOMIAL>[0][(crc ^ static_cast<UInt32>(c)) & 0xFF];
    return ~crc;
}

static_assert(checkValue<CRC32IEEE>() == 0xCBF43926);
static_assert(checkValue<CRC32C>() == 0xE3069283);

/// For long inputs, four independent registers take the four words of each 16 bytes, the technique of Google's
/// `crc32c`: one chain of slicing-by-8 waits for its lookups, while four chains keep the loads busy.
/// The table `k` gives the contribution of the byte `k` of 16, followed by the other 15 - k bytes. The first four
/// move a register by 16 bytes, and all eight, with the slicing tables, join the four registers in one step.
template <UInt32 POLYNOMIAL>
constexpr auto CRC32_STRIDE_TABLES = []
{
    const auto & slicing = CRC32_SLICING_TABLES<POLYNOMIAL>;
    std::array<std::array<UInt32, 256>, 16> all{};
    all[0] = slicing[0];
    for (size_t k = 1; k < 16; ++k)
        for (size_t byte = 0; byte < 256; ++byte)
            all[k][byte] = (all[k - 1][byte] >> 8) ^ slicing[0][all[k - 1][byte] & 0xFF];

    std::array<std::array<UInt32, 256>, 8> tables{};
    for (size_t k = 0; k < 8; ++k)
        tables[k] = all[15 - k];
    return tables;
}();

/// The size from which the four registers are used: they are joined in one step, so they are not slower even for 16 bytes.
constexpr size_t MIN_SIZE_FOR_STRIDES = 16;
constexpr size_t MIN_SIZE_FOR_STRIDE_LOOPS = 32;

/// The register after eight bytes, which are already added to it.
template <typename C>
ALWAYS_INLINE UInt32 crc32Word(UInt64 value)
{
    const auto & tables = CRC32_SLICING_TABLES<C::POLYNOMIAL>;
    return tables[7][value & 0xFF]
        ^ tables[6][(value >> 8) & 0xFF]
        ^ tables[5][(value >> 16) & 0xFF]
        ^ tables[4][(value >> 24) & 0xFF]
        ^ tables[3][(value >> 32) & 0xFF]
        ^ tables[2][(value >> 40) & 0xFF]
        ^ tables[1][(value >> 48) & 0xFF]
        ^ tables[0][value >> 56];
}

/// The register after the 2 and 1 bytes at `p`.
template <typename C>
ALWAYS_INLINE UInt32 crc32Step2(UInt32 crc, const UInt8 * p)
{
    const auto & tables = CRC32_SLICING_TABLES<C::POLYNOMIAL>;
    const UInt32 value = unalignedLoadLittleEndian<UInt16>(p) ^ crc;
    return (value >> 16) ^ tables[1][value & 0xFF] ^ tables[0][(value >> 8) & 0xFF];
}

/// Single bytes are loaded with `memcpy` everywhere: `UInt8` is `char8_t`, which may not alias the objects of the caller.
template <typename C>
ALWAYS_INLINE UInt32 crc32Step1(UInt32 crc, const UInt8 * p)
{
    const auto & tables = CRC32_SLICING_TABLES<C::POLYNOMIAL>;
    return (crc >> 8) ^ tables[0][(crc ^ static_cast<UInt32>(unalignedLoad<UInt8>(p))) & 0xFF];
}

/// The size is less than 16: a step of slicing-by-8, and the rest byte by byte. Steps of 4 and 2 bytes would make
/// the chain of dependent calls shorter, but with their branches the independent calls on a few bytes become slower
/// than with this loop.
template <typename C>
ALWAYS_INLINE UInt32 crc32Slicing(UInt32 crc, const UInt8 * p, size_t size)
{
    if (size & 8)
    {
        crc = crc32Word<C>(unalignedLoadLittleEndian<UInt64>(p) ^ crc);
        p += 8;
    }
    for (size_t i = 0; i < (size & 7); ++i, ++p)
        crc = crc32Step1<C>(crc, p);
    return crc;
}

/// For the sizes from `MIN_SIZE_FOR_STRIDES`; without `LOOPS`, below `MIN_SIZE_FOR_STRIDE_LOOPS`.
template <typename C, bool LOOPS>
ALWAYS_INLINE UInt32 crc32StridesImpl(UInt32 crc, const UInt8 * p, size_t size)
{
    const auto stride = [](UInt32 s, size_t first)
    {
        const auto & strides = CRC32_STRIDE_TABLES<C::POLYNOMIAL>;
        return strides[first][s & 0xFF] ^ strides[first + 1][(s >> 8) & 0xFF] ^ strides[first + 2][(s >> 16) & 0xFF]
            ^ strides[first + 3][s >> 24];
    };

    /// Each register holds its next four bytes of the message, with the contributions of the earlier bytes.
    UInt32 s0 = unalignedLoadLittleEndian<UInt32>(p) ^ crc;
    UInt32 s1 = unalignedLoadLittleEndian<UInt32>(p + 4);
    UInt32 s2 = unalignedLoadLittleEndian<UInt32>(p + 8);
    UInt32 s3 = unalignedLoadLittleEndian<UInt32>(p + 12);
    p += 16;
    size -= 16;
    const auto swath = [&](const UInt8 * q) ALWAYS_INLINE
    {
        s0 = unalignedLoadLittleEndian<UInt32>(q) ^ stride(s0, 0);
        s1 = unalignedLoadLittleEndian<UInt32>(q + 4) ^ stride(s1, 0);
        s2 = unalignedLoadLittleEndian<UInt32>(q + 8) ^ stride(s2, 0);
        s3 = unalignedLoadLittleEndian<UInt32>(q + 12) ^ stride(s3, 0);
    };
    if constexpr (LOOPS)
    {
        /// Four swaths in an iteration, as in Google's code: the loop itself is a part of the time.
        for (; size >= 64; p += 64, size -= 64)
        {
            swath(p);
            swath(p + 16);
            swath(p + 32);
            swath(p + 48);
        }
        for (; size >= 16; p += 16, size -= 16)
            swath(p);
    }

    /// The remaining whole words go to the registers in turn, which are renamed after each, so that `s0` is always
    /// the earliest of them: the chains stay independent, and the one that the previous checksum is in is the last.
    for (; size >= 4; p += 4, size -= 4)
    {
        const UInt32 next = unalignedLoadLittleEndian<UInt32>(p) ^ stride(s0, 0);
        s0 = s1;
        s1 = s2;
        s2 = s3;
        s3 = next;
    }

    /// The register of the 16 bytes in the registers, after a register of zero, in one step.
    crc = stride(s0, 0) ^ stride(s1, 4) ^ crc32Word<C>(s2 | (static_cast<UInt64>(s3) << 32));
    if (size & 2)
    {
        crc = crc32Step2<C>(crc, p);
        p += 2;
    }
    if (size & 1)
        crc = crc32Step1<C>(crc, p);
    return crc;
}

/// The code for the sizes from `MIN_SIZE_FOR_STRIDES` is not inlined, so that the code for short inputs stays small.
/// The sizes below `MIN_SIZE_FOR_STRIDE_LOOPS` have a function without the loops, which saves fewer registers.
template <typename C>
NO_INLINE UInt32 crc32Strides(UInt32 crc, const UInt8 * p, size_t size)
{
    return crc32StridesImpl<C, true>(crc, p, size);
}

template <typename C>
NO_INLINE UInt32 crc32StridesShort(UInt32 crc, const UInt8 * p, size_t size)
{
    return crc32StridesImpl<C, false>(crc, p, size);
}

/// The table code. Takes and returns the register.
template <typename C>
[[maybe_unused]] ALWAYS_INLINE UInt32 crc32Portable(UInt32 crc, const UInt8 * p, size_t size)
{
    if (size >= MIN_SIZE_FOR_STRIDE_LOOPS)
        return crc32Strides<C>(crc, p, size);
    if (size >= MIN_SIZE_FOR_STRIDES)
        return crc32StridesShort<C>(crc, p, size);
    return crc32Slicing<C>(crc, p, size);
}


#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)

ALWAYS_INLINE UInt64 loadWord(const UInt8 * p)
{
    return unalignedLoadLittleEndian<UInt64>(p);
}

/// The CRC32 instructions of the polynomial, for 1, 2, 4 and 8 bytes.
template <typename C>
ALWAYS_INLINE UInt32 crcInstruction(UInt32 crc, UInt8 value)
{
    if constexpr (std::is_same_v<C, CRC32C>)
        return __crc32cb(crc, value);
    else
        return __crc32b(crc, value);
}

template <typename C>
ALWAYS_INLINE UInt32 crcInstruction(UInt32 crc, UInt16 value)
{
    if constexpr (std::is_same_v<C, CRC32C>)
        return __crc32ch(crc, value);
    else
        return __crc32h(crc, value);
}

template <typename C>
ALWAYS_INLINE UInt32 crcInstruction(UInt32 crc, UInt32 value)
{
    if constexpr (std::is_same_v<C, CRC32C>)
        return __crc32cw(crc, value);
    else
        return __crc32w(crc, value);
}

template <typename C>
ALWAYS_INLINE UInt32 crcInstruction(UInt32 crc, UInt64 value)
{
    if constexpr (std::is_same_v<C, CRC32C>)
        return __crc32cd(crc, value);
    else
        return __crc32d(crc, value);
}

/// The CRC32 instructions for less than 8 bytes.
template <typename C>
ALWAYS_INLINE UInt32 crc32Tail(UInt32 crc, const UInt8 * p, size_t size)
{
    if (size & 4)
    {
        crc = crcInstruction<C>(crc, unalignedLoadLittleEndian<UInt32>(p));
        p += 4;
    }
    if (size & 2)
    {
        crc = crcInstruction<C>(crc, unalignedLoadLittleEndian<UInt16>(p));
        p += 2;
    }
    if (size & 1)
        crc = crcInstruction<C>(crc, unalignedLoad<UInt8>(p));
    return crc;
}

/// The CRC32 instructions one after another: the best for short inputs, 8 bytes per cycle at most.
template <typename C>
ALWAYS_INLINE UInt32 crc32Serial(UInt32 crc, const UInt8 * p, size_t size)
{
    for (; size >= 64; p += 64, size -= 64)
        for (size_t word = 0; word < 8; ++word)
            crc = crcInstruction<C>(crc, loadWord(p + 8 * word));
    if (size & 32)
    {
        for (size_t word = 0; word < 4; ++word)
            crc = crcInstruction<C>(crc, loadWord(p + 8 * word));
        p += 32;
    }
    if (size & 16)
    {
        crc = crcInstruction<C>(crc, loadWord(p));
        crc = crcInstruction<C>(crc, loadWord(p + 8));
        p += 16;
    }
    if (size & 8)
    {
        crc = crcInstruction<C>(crc, loadWord(p));
        p += 8;
    }
    return crc32Tail<C>(crc, p, size);
}

#endif


#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32) && defined(__ARM_FEATURE_AES) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__

/** The implementation for AArch64 with the CRC32 and PMULL (carry-less multiplication) instructions.
  *
  * A CPU like Neoverse V2 executes one CRC32 instruction (8 bytes) per cycle on a single port, and four vector
  * instructions per cycle on other ports, which is enough to "fold" 16 bytes per cycle (see below). Neither is fast
  * enough alone, but they do not compete. So the data is split: one third goes through the CRC32 instructions in three
  * independent streams, and two thirds go through folding in twelve independent lanes, all in one loop.
  * Cores with one PMULL per cycle (Neoverse N1) get less from the lanes, but still more than from a single method.
  *
  * That loop pays off from two or three kilobytes: there is a lot to bring together at its end. Medium inputs
  * are done by a simpler loop, where every vector is folded straight to the end of the input along with one stream
  * of CRC32 instructions. Short inputs are done in one step, with straight code for every size of the vector part,
  * and the shortest ones with the CRC32 instructions alone.
  *
  * Both loops have a variant with the EOR3 instruction (the XOR of three vectors, from the SHA3 extension), which
  * saves an instruction per fold. The extension is optional, so the variant is chosen at runtime.
  *
  * Folding is the technique from Intel's white paper "Fast CRC Computation for Generic Polynomials Using PCLMULQDQ
  * Instruction" (Gopal et al.), used in zlib-ng, libdeflate and Chromium's zlib. Combining it with streams of CRC32
  * instructions is described by Peter Cawley ("Faster CRC32 on the Apple M1", the `fast-crc32` project).
  *
  * A 128-bit vector loaded from the message holds a polynomial of a degree below 128: the first eight bytes (the low
  * half of the vector) are the higher terms. A vector `v` that is located n bits before another place of the message
  * can be moved there: v(x) * x^n = low(v) * x^(n + 64) + high(v) * x^n, and each half times a constant reduced
  * modulo P is one carry-less multiplication, which gives 96 bits. The sum of the two products is congruent to the
  * moved vector, so it is XORed with the vector at the target place: this is folding. Any number of vectors
  * are folded into one that is congruent to the whole message, and two CRC32 instructions reduce it to the register.
  *
  * The carry-less product of bit-reflected values is the reflected product shifted by one bit, and a 32-bit
  * constant in a 64-bit lane is shifted by another 32 bits. So the constant that multiplies a 64-bit half
  * by x^n is x^(n - 33) mod P.
  */

using Vector = uint64x2_t;

ALWAYS_INLINE Vector loadVector(const UInt8 * p)
{
    return vreinterpretq_u64_u8(vld1q_u8(reinterpret_cast<const uint8_t *>(p)));
}

/** Hides a value from the optimizer with an empty assembly statement. All the loads of the constants and of the data,
  * and all the operands of the multiplications go through this. Otherwise the optimizer is too clever in three ways.
  * It builds the constants from immediate values in general purpose registers. It keeps the halves of the multipliers
  * that are used many times in general purpose registers. And moving a value from there to a vector register takes
  * three cycles on the only port that executes the CRC32 instructions. Also, it loads every vector twice, by halves,
  * to avoid the instruction that multiplies the high halves: that is more instructions, and the number of instructions
  * is what limits the speed.
  */
ALWAYS_INLINE Vector hidden(Vector v)
{
    __asm__("" : "+w"(v));
    return v;
}

/// The carry-less product of the low halves, and of the high halves.
ALWAYS_INLINE Vector multiplyLow(Vector a, Vector b)
{
    return vreinterpretq_u64_p128(vmull_p64(vgetq_lane_p64(vreinterpretq_p64_u64(a), 0), vgetq_lane_p64(vreinterpretq_p64_u64(b), 0)));
}

ALWAYS_INLINE Vector multiplyHigh(Vector a, Vector b)
{
    return vreinterpretq_u64_p128(vmull_high_p64(vreinterpretq_p64_u64(a), vreinterpretq_p64_u64(b)));
}

/// The vector moved forward by the distance that the pair of multipliers stands for.
/// The multipliers are passed through the hiding, so that they stay in the same register for the next use.
ALWAYS_INLINE Vector moveForward(Vector v, Vector & multipliers)
{
    __asm__("" : "+w"(v), "+w"(multipliers));
    return veorq_u64(multiplyLow(v, multipliers), multiplyHigh(v, multipliers));
}

ALWAYS_INLINE Vector moveForward(Vector v, Vector && multipliers)
{
    return moveForward(v, multipliers);
}

/// A 32-bit value in the low half of a vector.
ALWAYS_INLINE Vector vectorOf(UInt32 value)
{
    return vsetq_lane_u64(value, vdupq_n_u64(0), 0);
}

/// The register after the message that is congruent to the vector, starting from the zero register.
template <typename C>
ALWAYS_INLINE UInt32 reduceVector(Vector v)
{
    return crcInstruction<C>(crcInstruction<C>(0, vgetq_lane_u64(v, 0)), vgetq_lane_u64(v, 1));
}

/// XOR of all the vectors as a balanced tree, because every XOR takes two cycles.
template <size_t N>
ALWAYS_INLINE Vector xorAll(std::array<Vector, N> & vectors)
{
    for (size_t step = 1; step < N; step *= 2)
        for (size_t i = 0; i + step < N; i += 2 * step)
            vectors[i] = veorq_u64(vectors[i], vectors[i + step]);
    return vectors[0];
}

/** One iteration of the loop of long inputs takes `STREAM_WORDS` words (of 8 bytes) from each of the three streams
  * of CRC32 instructions and `LANES` vectors. A block is k iterations and up to `LANES - 1` more vectors,
  * laid out as [stream 0][stream 1][stream 2][vectors], so the loads of every kind are sequential.
  */
constexpr size_t STREAM_WORDS = 4;
constexpr size_t LANES = 12;
constexpr size_t ITERATION_BYTES = 3 * 8 * STREAM_WORDS + 16 * LANES;
constexpr size_t MAX_BLOCK_ITERATIONS = 128;

/// The size that is enough for a block and for the alignment of its vectors.
constexpr size_t MIN_SIZE_FOR_BLOCKS = ITERATION_BYTES + 15;

/** The short inputs, from `MIN_SIZE_FOR_VECTORS`, are done in one step, without loops:
  * [S words][N vectors][less than 32 bytes], with separate straight code for every 32 bytes of the size,
  * up to `MAX_SHORT_WORDS` words in the first two parts. Below that, the CRC32 instructions alone are faster:
  * moving the initial register over the vectors takes as long as ten of them.
  */
constexpr size_t MIN_SIZE_FOR_VECTORS = 96;
constexpr size_t MAX_SHORT_WORDS = 36;

/** SHIFT_MULTIPLIERS[MAX_SHORT_WORDS - w] = x^(64 w - 33): the constant that multiplies a 64-bit value by x^(64 w).
  * The order is descending, so that a 128-bit load at the index (MAX_SHORT_WORDS - w - 1) gives the pair
  * {x^(64 w + 31), x^(64 w - 33)}, which moves a vector forward by w words.
  * The low half of this pair alone brings a 32-bit register that was obtained (w + 2) words before the end
  * of a vector to this vector: the register is the remainder of its part of the message times x^32, and the product,
  * which is in the low half of the vector, is 65 bits ahead: x^(64 w + 31) * x^65 = x^(64 (w + 2)) / x^32.
  * And the low 64 bits of the same product, when they are added to the high half of a vector, bring a register
  * from (w + 1) words before the end.
  */
template <typename C>
alignas(16) constexpr auto SHIFT_MULTIPLIERS = []
{
    std::array<UInt64, MAX_SHORT_WORDS + 1> multipliers{};
    UInt32 value = xPowModP<C>(64 - 33);
    const UInt32 step = xPowModP<C>(64);
    for (size_t w = 1; w <= MAX_SHORT_WORDS; ++w)
    {
        multipliers[MAX_SHORT_WORDS - w] = value;
        value = multiplyModP<C>(value, step);
    }
    return multipliers;
}();

/// The pair of multipliers that moves a vector forward by the number of words.
template <typename C>
ALWAYS_INLINE Vector shiftMultipliers(size_t words)
{
    return hidden(vld1q_u64(&SHIFT_MULTIPLIERS<C>[MAX_SHORT_WORDS - words - 1]));
}

/** BLOCK_MULTIPLIERS[k][i] brings the register of the stream i to the end of a block of k iterations (see above):
  * it is x^(64 w - 97), where w is the number of words in the streams after it and in the vectors of the iterations.
  */
template <typename C>
alignas(16) constexpr auto BLOCK_MULTIPLIERS = []
{
    std::array<std::array<UInt64, 4>, MAX_BLOCK_ITERATIONS + 1> multipliers{};
    std::array<UInt32, 3> steps{};
    std::array<UInt32, 3> current{};
    for (size_t i = 0; i < 3; ++i)
    {
        const size_t words_per_iteration = STREAM_WORDS * (2 - i) + 2 * LANES;
        current[i] = xPowModP<C>(64 * words_per_iteration - 97);
        steps[i] = xPowModP<C>(64 * words_per_iteration);
    }
    /// The distances grow by the same number of words with every iteration, so the next constant is one multiplication.
    for (size_t k = 1; k <= MAX_BLOCK_ITERATIONS; ++k)
    {
        for (size_t i = 0; i < 3; ++i)
        {
            multipliers[k][i] = current[i];
            current[i] = multiplyModP<C>(current[i], steps[i]);
        }
    }
    return multipliers;
}();

/** The pairs of multipliers that bring the lanes together at the end of a block. If the block ends with e extra
  * vectors, the last vector of the block belongs to the lane (e - 1), or to the last lane if there are none,
  * and the lane i is ((e + LANES - 1 - i) mod LANES) vectors before it. So the lane i takes the pair at the index
  * (LANES - e + i) of this table, which is two periods of the distances LANES - 1 ... 0.
  * The distance 0 has a pair too: it does not move a vector, but replaces it with a congruent one.
  */
template <typename C>
alignas(16) constexpr auto MERGE_MULTIPLIERS = []
{
    std::array<UInt64, 4 * LANES> multipliers{};
    for (size_t i = 0; i < 2 * LANES; ++i)
    {
        const size_t words = 2 * (LANES - 1 - i % LANES);
        /// x^(-33) for the distance 0.
        multipliers[2 * i] = xPowModP<C>(64 * words + 31);
        multipliers[2 * i + 1] = xPowModP<C>(words ? 64 * words - 33 : C::ORDER - 33);
    }
    return multipliers;
}();

/** A vector that is congruent to the block of k iterations and `extra` vectors, after the register `crc`.
  * With EOR3 (the XOR of three vectors, from the SHA3 extension), a fold takes three instructions instead of four.
  * Neoverse V2 executes only one of them per cycle, so only every second lane is folded this way: more than that does not help.
  */
template <typename C, bool USE_EOR3>
ALWAYS_INLINE Vector crc32BlockImpl(UInt32 crc, const UInt8 * p, size_t k, size_t extra)
{
    const size_t stream_bytes = 8 * STREAM_WORDS * k;
    const UInt8 * stream0 = p;
    const UInt8 * stream1 = p + stream_bytes;
    const UInt8 * stream2 = p + 2 * stream_bytes;
    const UInt8 * vectors = p + 3 * stream_bytes;

    /// The first stream continues the previous data.
    UInt32 crc0 = crc;
    UInt32 crc1 = 0;
    UInt32 crc2 = 0;
    std::array<Vector, LANES> lanes{};

    /// The first iteration only loads the lanes.
    for (size_t lane = 0; lane < LANES; ++lane)
        lanes[lane] = loadVector(vectors + 16 * lane);
    for (size_t word = 0; word < STREAM_WORDS; ++word)
    {
        crc0 = crcInstruction<C>(crc0, loadWord(stream0 + 8 * word));
        crc1 = crcInstruction<C>(crc1, loadWord(stream1 + 8 * word));
        crc2 = crcInstruction<C>(crc2, loadWord(stream2 + 8 * word));
    }
    stream0 += 8 * STREAM_WORDS;
    stream1 += 8 * STREAM_WORDS;
    stream2 += 8 * STREAM_WORDS;
    vectors += 16 * LANES;

    Vector multipliers = shiftMultipliers<C>(2 * LANES);
    if (k > 1)
    {
        const UInt8 * vectors_end = vectors + 16 * LANES * (k - 1);

        /** The loop is in assembly, because the order of the instructions matters as much as their number, and it cannot
          * be controlled otherwise. Neoverse V2 runs this loop at the limit of three resources at once: four vector
          * instructions and one CRC32 instruction per cycle, and about six and a half instructions per cycle in total.
          * The instruction scheduler of the compiler gathers the CRC32 instructions together, but the CPU
          * does not take more than two of them per cycle, and what is behind them waits: that costs a quarter of the speed.
          * So the CRC32 instructions are spread, one or two after every fold. The lanes are folded in pairs:
          * the two multiplications of a lane are independent, and its two XORs are not.
          *
          * A fold of a lane A with the next vector of the data D: A = low(A) * low(multipliers) ^ high(A) * high(multipliers) ^ D.
          */
#define CRC32_FOLD_TWO_PRODUCTS(A, B, OFFSET) \
    "ldp q16, q17, [%[vectors], #" #OFFSET "]\n" \
    "pmull v18.1q, %[" #A "].1d, %[multipliers].1d\n" \
    "pmull v19.1q, %[" #B "].1d, %[multipliers].1d\n" \
    "pmull2 %[" #A "].1q, %[" #A "].2d, %[multipliers].2d\n" \
    "pmull2 %[" #B "].1q, %[" #B "].2d, %[multipliers].2d\n"

#define CRC32_FOLD_TWO(A, B, OFFSET) \
    CRC32_FOLD_TWO_PRODUCTS(A, B, OFFSET) \
    "eor %[" #A "].16b, %[" #A "].16b, v18.16b\n" \
    "eor %[" #B "].16b, %[" #B "].16b, v19.16b\n" \
    "eor %[" #A "].16b, %[" #A "].16b, v16.16b\n" \
    "eor %[" #B "].16b, %[" #B "].16b, v17.16b\n"

#define CRC32_FOLD_TWO_WITH_EOR3(A, B, OFFSET) \
    CRC32_FOLD_TWO_PRODUCTS(A, B, OFFSET) \
    "eor3 %[" #A "].16b, %[" #A "].16b, v18.16b, v16.16b\n" \
    "eor %[" #B "].16b, %[" #B "].16b, v19.16b\n" \
    "eor %[" #B "].16b, %[" #B "].16b, v17.16b\n"

#define CRC32_BLOCK_LOOP(FOLD, CRC) \
    __asm__( \
        ".p2align 5\n" \
        "1:\n" \
        "ldp x9, x10, [%[stream0]]\n" \
        "ldp x11, x12, [%[stream1]]\n" \
        "ldp x13, x14, [%[stream2]]\n" \
        CRC " %w[crc0], %w[crc0], x9\n" \
        FOLD(lane0, lane1, 0) \
        CRC " %w[crc1], %w[crc1], x11\n" \
        CRC " %w[crc2], %w[crc2], x13\n" \
        FOLD(lane2, lane3, 32) \
        CRC " %w[crc0], %w[crc0], x10\n" \
        CRC " %w[crc1], %w[crc1], x12\n" \
        FOLD(lane4, lane5, 64) \
        CRC " %w[crc2], %w[crc2], x14\n" \
        "ldp x9, x10, [%[stream0], #16]\n" \
        "ldp x11, x12, [%[stream1], #16]\n" \
        "ldp x13, x14, [%[stream2], #16]\n" \
        CRC " %w[crc0], %w[crc0], x9\n" \
        FOLD(lane6, lane7, 96) \
        CRC " %w[crc1], %w[crc1], x11\n" \
        CRC " %w[crc2], %w[crc2], x13\n" \
        FOLD(lane8, lane9, 128) \
        CRC " %w[crc0], %w[crc0], x10\n" \
        CRC " %w[crc1], %w[crc1], x12\n" \
        FOLD(lane10, lane11, 160) \
        CRC " %w[crc2], %w[crc2], x14\n" \
        "add %[stream0], %[stream0], #32\n" \
        "add %[stream1], %[stream1], #32\n" \
        "add %[stream2], %[stream2], #32\n" \
        "add %[vectors], %[vectors], #192\n" \
        "cmp %[vectors], %[vectors_end]\n" \
        "b.ne 1b\n" \
        : [lane0] "+w"(lanes[0]), [lane1] "+w"(lanes[1]), [lane2] "+w"(lanes[2]), [lane3] "+w"(lanes[3]), \
          [lane4] "+w"(lanes[4]), [lane5] "+w"(lanes[5]), [lane6] "+w"(lanes[6]), [lane7] "+w"(lanes[7]), \
          [lane8] "+w"(lanes[8]), [lane9] "+w"(lanes[9]), [lane10] "+w"(lanes[10]), [lane11] "+w"(lanes[11]), \
          [crc0] "+r"(crc0), [crc1] "+r"(crc1), [crc2] "+r"(crc2), \
          [stream0] "+r"(stream0), [stream1] "+r"(stream1), [stream2] "+r"(stream2), [vectors] "+r"(vectors) \
        : [multipliers] "w"(multipliers), [vectors_end] "r"(vectors_end) \
        : "x9", "x10", "x11", "x12", "x13", "x14", "v16", "v17", "v18", "v19", "cc", "memory")

        static_assert(STREAM_WORDS == 4 && LANES == 12);
        if constexpr (USE_EOR3 && std::is_same_v<C, CRC32C>)
            CRC32_BLOCK_LOOP(CRC32_FOLD_TWO_WITH_EOR3, "crc32cx");
        else if constexpr (USE_EOR3)
            CRC32_BLOCK_LOOP(CRC32_FOLD_TWO_WITH_EOR3, "crc32x");
        else if constexpr (std::is_same_v<C, CRC32C>)
            CRC32_BLOCK_LOOP(CRC32_FOLD_TWO, "crc32cx");
        else
            CRC32_BLOCK_LOOP(CRC32_FOLD_TWO, "crc32x");

#undef CRC32_BLOCK_LOOP
#undef CRC32_FOLD_TWO_WITH_EOR3
#undef CRC32_FOLD_TWO
#undef CRC32_FOLD_TWO_PRODUCTS
    }

    /** The registers of the streams are brought to the end of the iterations, and then, together, to the end of the block.
      * They are the last to be ready, so they do not go through the lanes.
      */
    const Vector registers01 = vsetq_lane_u64(crc1, vectorOf(crc0), 1);
    const Vector streams = veorq_u64(
        moveForward(registers01, vld1q_u64(BLOCK_MULTIPLIERS<C>[k].data())),
        multiplyLow(hidden(vectorOf(crc2)), hidden(vld1q_u64(BLOCK_MULTIPLIERS<C>[k].data() + 2))));
    const Vector moved_streams = moveForward(streams, vld1q_u64(MERGE_MULTIPLIERS<C>.data() + 2 * (LANES - 1 - extra)));

    /// The extra vectors are a part of one more iteration: for the first lanes only.
    const auto foldExtra = [&](size_t lane) ALWAYS_INLINE
    {
        lanes[lane] = veorq_u64(moveForward(lanes[lane], multipliers), loadVector(vectors + 16 * lane));
    };
    static_assert(LANES == 12);
    switch (extra)
    {
        case 11: foldExtra(10); [[fallthrough]];
        case 10: foldExtra(9); [[fallthrough]];
        case 9: foldExtra(8); [[fallthrough]];
        case 8: foldExtra(7); [[fallthrough]];
        case 7: foldExtra(6); [[fallthrough]];
        case 6: foldExtra(5); [[fallthrough]];
        case 5: foldExtra(4); [[fallthrough]];
        case 4: foldExtra(3); [[fallthrough]];
        case 3: foldExtra(2); [[fallthrough]];
        case 2: foldExtra(1); [[fallthrough]];
        case 1: foldExtra(0); [[fallthrough]];
        default: break;
    }

    /// Every lane is moved to the place of the last vector of the block, and all of them are summed at once.
    const UInt64 * merge_multipliers = MERGE_MULTIPLIERS<C>.data() + 2 * (LANES - extra);
    std::array<Vector, LANES> parts{};
    for (size_t lane = 0; lane < LANES; ++lane)
        parts[lane] = moveForward(lanes[lane], vld1q_u64(merge_multipliers + 2 * lane));
    return veorq_u64(xorAll(parts), moved_streams);
}

template <typename C>
NO_INLINE Vector crc32Block(UInt32 crc, const UInt8 * p, size_t k, size_t extra)
{
    return crc32BlockImpl<C, false>(crc, p, k, extra);
}

template <typename C>
__attribute__((target("sha3"))) NO_INLINE Vector crc32BlockWithEOR3(UInt32 crc, const UInt8 * p, size_t k, size_t extra)
{
    return crc32BlockImpl<C, true>(crc, p, k, extra);
}

/** The register after an input in one step. The layout is [S words][N vectors][less than 32 bytes].
  * Every vector is moved to the place of the last one with its own multipliers, and all of them are summed at once,
  * while the words go through the CRC32 instructions: there are no loops and no chains.
  */
template <typename C, size_t N, size_t S>
ALWAYS_INLINE UInt32 crc32Vectors(UInt32 crc, const UInt8 * p, size_t size)
{
    UInt32 stream_crc = 0;
    for (size_t word = 0; word < S; ++word)
        stream_crc = crcInstruction<C>(stream_crc, loadWord(p + 8 * word));

    const UInt8 * vectors = p + 8 * S;
    std::array<Vector, N + 1> parts{};
    for (size_t i = 0; i + 1 < N; ++i)
        parts[i] = moveForward(loadVector(vectors + 16 * i), shiftMultipliers<C>(2 * (N - 1 - i)));
    parts[N - 1] = loadVector(vectors + 16 * (N - 1));
    /// The register of the stream was obtained (2 * N) words before the end.
    parts[N] = S ? multiplyLow(hidden(vectorOf(stream_crc)), shiftMultipliers<C>(2 * N - 2)) : vdupq_n_u64(0);

    const Vector sum = xorAll(parts);
    const UInt64 low = vgetq_lane_u64(sum, 0);
    UInt64 high = vgetq_lane_u64(sum, 1);

    /** The initial register is moved over the whole piece separately, as a 64-bit product that belongs to the high
      * half of the sum, and joins right before the last CRC32 instruction. So the chain from the previous checksum
      * to the next one is short, and a sequence of calls on small pieces is not bound by the latency of the folding.
      */
    constexpr size_t words = S + 2 * N;
    static_assert(words <= MAX_SHORT_WORDS);
    high ^= vgetq_lane_u64(multiplyLow(hidden(vectorOf(crc)), shiftMultipliers<C>(words - 1)), 0);

    crc = crcInstruction<C>(crcInstruction<C>(0, low), high);
    return crc32Serial<C>(crc, p + 8 * words, size - 8 * words);
}

/// The size is from `MIN_SIZE_FOR_VECTORS` to `MIN_SIZE_FOR_DIRECT`. Returns the checksum, not the register.
template <typename C>
NO_INLINE UInt32 crc32Short(UInt32 crc, const UInt8 * p, size_t size)
{
    /** The numbers of vectors and of words for the CRC32 instructions are found by measurement on Neoverse V2,
      * as the best on average for all the numbers of the bytes after the vectors, with and without alignment.
      * These bytes go through the CRC32 instructions after everything else, and the CPU keeps few of the instructions
      * that wait for their only port. So more words are better only for the sizes that are multiples of 32,
      * and worse, by more than that, when up to six more instructions wait at the end.
      */
    switch (size / 32)
    {
        case 3: return ~crc32Vectors<C, 6, 0>(crc, p, size);
        case 4: return ~crc32Vectors<C, 8, 0>(crc, p, size);
        case 5: return ~crc32Vectors<C, 8, 4>(crc, p, size);
        case 6: return ~crc32Vectors<C, 8, 8>(crc, p, size);
        case 7: return ~crc32Vectors<C, 10, 8>(crc, p, size);
        case 8: return ~crc32Vectors<C, 10, 12>(crc, p, size);
        default: return ~crc32Vectors<C, 11, 14>(crc, p, size);
    }
}

/** The inputs of medium sizes are folded directly: every vector is moved to the place of the last one with its own
  * multipliers, as in the code for short inputs, but in a loop, and a third of the input goes through the CRC32
  * instructions in the same loop. There are no lanes to bring together at the end, so there is almost nothing to do
  * outside of the loop. The price is a table of multipliers for every distance, which is read along with the data,
  * and four multiplications per vector that do not wait for anything, instead of two that do.
  */
constexpr size_t MAX_DIRECT_VECTORS = 128;

/** The pairs of multipliers that move a vector forward by d vectors, at the index 2 * (MAX_DIRECT_VECTORS - d).
  * The order is descending, as the distances of the consecutive vectors are.
  * The distance 0 has a pair too: it does not move a vector, but replaces it with a congruent one.
  */
template <typename C>
alignas(16) constexpr auto DIRECT_MULTIPLIERS = []
{
    std::array<UInt64, 2 * (MAX_DIRECT_VECTORS + 1)> multipliers{};
    /// x^(-33) is x^(ORDER - 33).
    UInt32 low = xPowModP<C>(31);
    UInt32 high = xPowModP<C>(C::ORDER - 33);
    const UInt32 step = xPowModP<C>(128);
    for (size_t d = 0; d <= MAX_DIRECT_VECTORS; ++d)
    {
        multipliers[2 * (MAX_DIRECT_VECTORS - d)] = low;
        multipliers[2 * (MAX_DIRECT_VECTORS - d) + 1] = high;
        low = multiplyModP<C>(low, step);
        high = multiplyModP<C>(high, step);
    }
    return multipliers;
}();

/// One iteration of the direct folding: four vectors and four words of the stream.
constexpr size_t DIRECT_ITERATION_BYTES = 4 * 16 + 4 * 8;

/// The sizes of the direct folding, found by measurement on Neoverse V2. With EOR3, it is faster, and wins for longer inputs.
constexpr size_t MIN_SIZE_FOR_DIRECT = 303;
constexpr size_t MAX_SIZE_FOR_DIRECT = 1919;
constexpr size_t MAX_SIZE_FOR_DIRECT_WITH_EOR3 = 2975;

/// It needs an iteration and the bytes after the last aligned vector.
static_assert(MIN_SIZE_FOR_DIRECT >= DIRECT_ITERATION_BYTES + 15);
/// Every iteration is four vectors, and there are up to five more.
static_assert(4 * (std::max(MAX_SIZE_FOR_DIRECT, MAX_SIZE_FOR_DIRECT_WITH_EOR3) / DIRECT_ITERATION_BYTES) + 5 <= MAX_DIRECT_VECTORS);
/// What is shorter fits in the code for short inputs, and what is longer is enough for the blocks.
static_assert(MIN_SIZE_FOR_DIRECT <= 8 * MAX_SHORT_WORDS + 32);
static_assert(std::min(MAX_SIZE_FOR_DIRECT, MAX_SIZE_FOR_DIRECT_WITH_EOR3) + 1 >= MIN_SIZE_FOR_BLOCKS);

/** The layout is [stream][vectors][less than 16 bytes]. The stream goes forward from the beginning and continues
  * the previous data, so the initial register needs nothing special. The vectors are aligned and go backward from the end,
  * so their distances count from zero, and nothing has to be calculated before the loop: an iteration takes four vectors
  * and four words of the stream, until they meet.
  * With EOR3 (the XOR of three vectors, from the SHA3 extension), a vector takes three instructions instead of four.
  * Returns the checksum, not the register.
  */
template <typename C, bool USE_EOR3>
ALWAYS_INLINE UInt32 crc32DirectImpl(UInt32 crc, const UInt8 * p, size_t size)
{
    const UInt8 * end = p + size;
    const size_t tail = reinterpret_cast<uintptr_t>(end) % 16;
    const UInt8 * stream = p;
    const UInt8 * vectors = end - tail;
    /// The multipliers of a vector are as far before this pointer as the vector is before `vectors`.
    const UInt64 * multipliers = DIRECT_MULTIPLIERS<C>.data() + DIRECT_MULTIPLIERS<C>.size();
    std::array<Vector, 4> sums = {vdupq_n_u64(0), vdupq_n_u64(0), vdupq_n_u64(0), vdupq_n_u64(0)};

    /// The loop is in assembly for the same reasons as the loop of long inputs: see above.
    /// The products of the halves of the vectors D0 and D1 with the multipliers M0 and M1, and their sums with A and B.
#define CRC32_DIRECT_PRODUCTS(D0, D1, M0, M1) \
    "pmull v24.1q, " D0 ".1d, " M0 ".1d\n" \
    "pmull v25.1q, " D1 ".1d, " M1 ".1d\n" \
    "pmull2 " D0 ".1q, " D0 ".2d, " M0 ".2d\n" \
    "pmull2 " D1 ".1q, " D1 ".2d, " M1 ".2d\n"

#define CRC32_DIRECT_FOLD(A, B, D0, D1, M0, M1) \
    CRC32_DIRECT_PRODUCTS(D0, D1, M0, M1) \
    "eor " D0 ".16b, " D0 ".16b, v24.16b\n" \
    "eor " D1 ".16b, " D1 ".16b, v25.16b\n" \
    "eor %[" #A "].16b, %[" #A "].16b, " D0 ".16b\n" \
    "eor %[" #B "].16b, %[" #B "].16b, " D1 ".16b\n"

#define CRC32_DIRECT_FOLD_WITH_EOR3(A, B, D0, D1, M0, M1) \
    CRC32_DIRECT_PRODUCTS(D0, D1, M0, M1) \
    "eor3 %[" #A "].16b, %[" #A "].16b, " D0 ".16b, v24.16b\n" \
    "eor3 %[" #B "].16b, %[" #B "].16b, " D1 ".16b, v25.16b\n"

#define CRC32_DIRECT_LOOP(FOLD, CRC) \
    __asm__( \
        ".p2align 5\n" \
        "1:\n" \
        "ldp x9, x10, [%[stream]]\n" \
        "ldp x11, x12, [%[stream], #16]\n" \
        "ldp q16, q17, [%[vectors], #-32]\n" \
        "ldp q20, q21, [%[multipliers], #-32]\n" \
        CRC " %w[crc], %w[crc], x9\n" \
        FOLD(sum0, sum1, "v16", "v17", "v20", "v21") \
        CRC " %w[crc], %w[crc], x10\n" \
        "ldp q18, q19, [%[vectors], #-64]!\n" \
        "ldp q22, q23, [%[multipliers], #-64]!\n" \
        CRC " %w[crc], %w[crc], x11\n" \
        FOLD(sum2, sum3, "v18", "v19", "v22", "v23") \
        CRC " %w[crc], %w[crc], x12\n" \
        "add %[stream], %[stream], #32\n" \
        "subs %[left], %[left], #96\n" \
        "b.hs 1b\n" \
        : [sum0] "+w"(sums[0]), [sum1] "+w"(sums[1]), [sum2] "+w"(sums[2]), [sum3] "+w"(sums[3]), \
          [crc] "+r"(crc), [stream] "+r"(stream), [vectors] "+r"(vectors), [multipliers] "+r"(multipliers), [left] "+r"(left) \
        : \
        : "x9", "x10", "x11", "x12", "v16", "v17", "v18", "v19", "v20", "v21", "v22", "v23", "v24", "v25", "cc", "memory")

    /// What is between the stream and the vectors, minus an iteration. The size is enough for one iteration.
    static_assert(DIRECT_ITERATION_BYTES == 96);
    size_t left = static_cast<size_t>(vectors - stream) - DIRECT_ITERATION_BYTES;
    if constexpr (USE_EOR3 && std::is_same_v<C, CRC32C>)
        CRC32_DIRECT_LOOP(CRC32_DIRECT_FOLD_WITH_EOR3, "crc32cx");
    else if constexpr (USE_EOR3)
        CRC32_DIRECT_LOOP(CRC32_DIRECT_FOLD_WITH_EOR3, "crc32x");
    else if constexpr (std::is_same_v<C, CRC32C>)
        CRC32_DIRECT_LOOP(CRC32_DIRECT_FOLD, "crc32cx");
    else
        CRC32_DIRECT_LOOP(CRC32_DIRECT_FOLD, "crc32x");

#undef CRC32_DIRECT_LOOP
#undef CRC32_DIRECT_FOLD_WITH_EOR3
#undef CRC32_DIRECT_FOLD
#undef CRC32_DIRECT_PRODUCTS

    /// Less than an iteration is left between them: up to five vectors, and less than 16 bytes for the stream.
    const size_t gap = left + DIRECT_ITERATION_BYTES;
    const size_t extra = gap / 16;
    const auto foldExtra = [&](size_t sum, size_t distance) ALWAYS_INLINE
    {
        sums[sum] = veorq_u64(sums[sum], moveForward(loadVector(vectors - 16 * distance), vld1q_u64(multipliers - 2 * distance)));
    };
    switch (extra)
    {
        case 5: foldExtra(0, 5); [[fallthrough]];
        case 4: foldExtra(3, 4); [[fallthrough]];
        case 3: foldExtra(2, 3); [[fallthrough]];
        case 2: foldExtra(1, 2); [[fallthrough]];
        case 1: foldExtra(0, 1); [[fallthrough]];
        default: break;
    }
    crc = crc32Serial<C>(crc, stream, gap % 16);

    const Vector sum = xorAll(sums);

    /** The register of the stream was obtained as many vectors before the end of the last vector as there are vectors.
      * It is brought there as a 64-bit product that belongs to the high half of the sum, and joins right before
      * the last CRC32 instruction. Its multiplier is the second one of the pair before the pairs of the vectors.
      */
    const Vector stream_multiplier = hidden(vld1q_u64(multipliers - 2 * extra - 1));
    const UInt64 low = vgetq_lane_u64(sum, 0);
    const UInt64 high = vgetq_lane_u64(sum, 1) ^ vgetq_lane_u64(multiplyLow(hidden(vectorOf(crc)), stream_multiplier), 0);
    crc = crcInstruction<C>(crcInstruction<C>(0, low), high);
    return ~crc32Serial<C>(crc, end - tail, tail);
}

template <typename C>
NO_INLINE UInt32 crc32Direct(UInt32 crc, const UInt8 * p, size_t size)
{
    return crc32DirectImpl<C, false>(crc, p, size);
}

template <typename C>
__attribute__((target("sha3"))) NO_INLINE UInt32 crc32DirectWithEOR3(UInt32 crc, const UInt8 * p, size_t size)
{
    return crc32DirectImpl<C, true>(crc, p, size);
}

/// For the sizes from `MIN_SIZE_FOR_BLOCKS`. Returns the checksum, not the register.
template <typename C>
NO_INLINE UInt32 crc32Long(UInt32 crc, const UInt8 * p, size_t size, bool use_eor3)
{
    const auto block = [&](const UInt8 * begin, size_t k, size_t extra) ALWAYS_INLINE
    {
        return reduceVector<C>(use_eor3 ? crc32BlockWithEOR3<C>(crc, begin, k, extra) : crc32Block<C>(crc, begin, k, extra));
    };

    while (true)
    {
        const size_t k = std::min((size - 15) / ITERATION_BYTES, MAX_BLOCK_ITERATIONS);
        const size_t rest = size - k * ITERATION_BYTES;

        /** The loads of the vectors are aligned: a vector load that is not aligned takes two loads on Neoverse V2.
          * The bytes before the block go through the CRC32 instructions as a continuation of the previous data.
          */
        const size_t padding = (16 - reinterpret_cast<uintptr_t>(p) % 16) % 16;
        if (rest - padding >= MIN_SIZE_FOR_BLOCKS)
        {
            /// This is not the last block.
            crc = crc32Serial<C>(crc, p, padding);
            crc = block(p + padding, k, 0);
            p += padding + k * ITERATION_BYTES;
            size -= padding + k * ITERATION_BYTES;
            continue;
        }

        /// The last block ends where the last whole vector of the input does, and takes as many extra vectors as it can.
        const size_t tail = reinterpret_cast<uintptr_t>(p + size) % 16;
        const size_t extra = std::min((rest - tail) / 16, LANES - 1);
        const size_t front = rest - tail - 16 * extra;
        crc = crc32Serial<C>(crc, p, front);
        crc = block(p + front, k, extra);
        return ~crc32Serial<C>(crc, p + size - tail, tail);
    }
}

/** Whether the EOR3 instruction can be used. If it is not in the baseline of the build, it is checked at runtime,
  * once, at the start of the program: a checksum that is calculated before that (in the initialization of another
  * translation unit) is calculated without it.
  */
#if defined(__ARM_FEATURE_SHA3)
constexpr bool has_eor3 = true;
#else
const bool has_eor3 = CPUFeatures::instance().sha3;
#endif

/// Takes and returns the checksum, not the register.
template <typename C>
ALWAYS_INLINE UInt32 crc32Impl(UInt32 crc, const UInt8 * p, size_t size)
{
    if (size < MIN_SIZE_FOR_VECTORS)
        return ~crc32Serial<C>(~crc, p, size);
    if (size < MIN_SIZE_FOR_DIRECT)
        return crc32Short<C>(~crc, p, size);
    if (has_eor3)
    {
        if (size <= MAX_SIZE_FOR_DIRECT_WITH_EOR3)
            return crc32DirectWithEOR3<C>(~crc, p, size);
        return crc32Long<C>(~crc, p, size, true);
    }
    if (size <= MAX_SIZE_FOR_DIRECT)
        return crc32Direct<C>(~crc, p, size);
    return crc32Long<C>(~crc, p, size, false);
}

#elif defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)

template <typename C>
ALWAYS_INLINE UInt32 crc32Impl(UInt32 crc, const UInt8 * p, size_t size)
{
    return ~crc32Serial<C>(~crc, p, size);
}

#elif defined(__x86_64__)

/** The implementation for x86-64 with the PCLMULQDQ (carry-less multiplication) instruction.
  *
  * This is folding, the technique from Intel's white paper "Fast CRC Computation for Generic Polynomials Using PCLMULQDQ
  * Instruction" (Gopal et al.), in the form that is used in libdeflate, zlib-ng, Chromium's zlib and the Linux kernel.
  *
  * A 128-bit vector loaded from the message holds a polynomial of a degree below 128: the first eight bytes (the low
  * half of the vector) are the higher terms. A vector `v` that is located n bits before another place of the message
  * can be moved there: v(x) * x^n = low(v) * x^(n + 64) + high(v) * x^n, and each half times a constant reduced
  * modulo P is one carry-less multiplication, which gives 96 bits. The sum of the two products is congruent to the
  * moved vector, so it is XORed with the vector at the target place: this is folding. Eight vectors are folded
  * independently with the data that is eight vectors further, then they are folded into each other, down to
  * one 128-bit vector that is congruent to the whole message, and it is reduced to the register.
  *
  * The carry-less product of bit-reflected values is the reflected product shifted by one bit, and a 32-bit
  * constant in a 64-bit lane is shifted by another 32 bits. So the constant that multiplies a 64-bit half
  * by x^n is x^(n - 33) mod P.
  *
  * The code is compiled three times, for the vectors of 128, 256 and 512 bits. VPCLMULQDQ does the same
  * for every 128-bit lane of a wider vector, so the lanes of a vector are just more streams to fold.
  * The first is the baseline of the build, and the others are chosen at runtime.
  */

/// The multipliers that move a 128-bit vector forward by the number of bits: for its low half and for its high half.
struct FoldMultipliers
{
    UInt64 low;
    UInt64 high;
};

template <typename C>
constexpr FoldMultipliers foldMultipliers(size_t bits)
{
    return {xPowModP<C>(bits + 31), xPowModP<C>(bits - 33)};
}

ALWAYS_INLINE __m128i makeVector(UInt64 low, UInt64 high)
{
    return _mm_set_epi64x(static_cast<Int64>(high), static_cast<Int64>(low));
}

/** The constants of the Barrett reduction: floor(x^95 / P(x)), bit-reflected in 64 bits, and P(x) itself,
  * bit-reflected in 33 bits.
  */
template <typename C>
constexpr UInt64 CRC32_BARRETT_QUOTIENT = []
{
    /// The long division, in the natural order of bits: the coefficient of x^i is the bit i.
    UInt64 polynomial = UInt64(1) << 32;
    for (size_t i = 0; i < 32; ++i)
        if (C::POLYNOMIAL & (UInt32(1) << i))
            polynomial |= UInt64(1) << (31 - i);

    UInt64 quotient = 0;
    UInt64 remainder = UInt64(1) << 32;
    for (size_t i = 0; i < 64; ++i)
    {
        /// The quotient is produced from x^63 down, and it is reflected at once: x^63 is the bit 0.
        if (remainder >> 32)
        {
            quotient |= UInt64(1) << i;
            remainder ^= polynomial;
        }
        remainder <<= 1;
    }
    return quotient;
}();

template <typename C>
constexpr UInt64 CRC32_POLYNOMIAL_WITH_X32 = (UInt64(C::POLYNOMIAL) << 1) | 1;

/** PSHUFB with the 16 bytes from the index n moves the first n bytes of a vector to its end and zeroes the rest.
  * With the 16 bytes from the index (16 + n), it moves the last (16 - n) bytes to the beginning,
  * and the bytes after them have the high bit set, which also makes them a mask for a blend.
  */
alignas(16) constexpr auto CRC32_SHIFTS = []
{
    std::array<uint8_t, 48> shifts{};
    for (size_t i = 0; i < 16; ++i)
    {
        shifts[i] = 0xFF;
        shifts[16 + i] = static_cast<uint8_t>(i);
        shifts[32 + i] = 0xFF;
    }
    return shifts;
}();

/// The operations on the vectors of each size. Every 128-bit lane of a vector is folded on its own.
#if defined(__PCLMUL__) && defined(__SSE4_1__)

struct CRC32Vector128
{
    using Type = __m128i;
    static constexpr size_t SIZE = 16;

    ALWAYS_INLINE static Type load(const UInt8 * p) { return _mm_loadu_si128(reinterpret_cast<const __m128i *>(p)); }
    ALWAYS_INLINE static Type zero() { return _mm_setzero_si128(); }
    ALWAYS_INLINE static Type xorRegister(Type v, UInt32 crc) { return _mm_xor_si128(v, _mm_cvtsi32_si128(static_cast<int>(crc))); }

    template <typename C, size_t BITS>
    ALWAYS_INLINE static Type multipliers()
    {
        static constexpr FoldMultipliers m = foldMultipliers<C>(BITS);
        return makeVector(m.low, m.high);
    }

    /// `v` moved forward and XORed with `data`.
    ALWAYS_INLINE static Type fold(Type v, Type data, Type multipliers)
    {
        return _mm_xor_si128(_mm_xor_si128(data, _mm_clmulepi64_si128(v, multipliers, 0x00)), _mm_clmulepi64_si128(v, multipliers, 0x11));
    }

    template <typename C>
    ALWAYS_INLINE static __m128i foldTo128(Type v) { return v; }
};

#endif

#pragma clang attribute push(__attribute__((target("avx2,vpclmulqdq,pclmul"))), apply_to = function)

struct CRC32Vector256
{
    using Type = __m256i;
    static constexpr size_t SIZE = 32;

    ALWAYS_INLINE static Type load(const UInt8 * p) { return _mm256_loadu_si256(reinterpret_cast<const __m256i *>(p)); }
    ALWAYS_INLINE static Type zero() { return _mm256_setzero_si256(); }

    ALWAYS_INLINE static Type xorRegister(Type v, UInt32 crc)
    {
        return _mm256_xor_si256(v, _mm256_zextsi128_si256(_mm_cvtsi32_si128(static_cast<int>(crc))));
    }

    template <typename C, size_t BITS>
    ALWAYS_INLINE static Type multipliers()
    {
        static constexpr FoldMultipliers m = foldMultipliers<C>(BITS);
        return _mm256_broadcastsi128_si256(makeVector(m.low, m.high));
    }

    ALWAYS_INLINE static Type fold(Type v, Type data, Type multipliers)
    {
        return _mm256_xor_si256(
            _mm256_xor_si256(data, _mm256_clmulepi64_epi128(v, multipliers, 0x00)), _mm256_clmulepi64_epi128(v, multipliers, 0x11));
    }

    /// The first lane is moved to the place of the second one.
    template <typename C>
    ALWAYS_INLINE static __m128i foldTo128(Type v)
    {
        static constexpr FoldMultipliers m = foldMultipliers<C>(128);
        const __m128i multipliers = makeVector(m.low, m.high);
        const __m128i first = _mm256_castsi256_si128(v);
        const __m128i second = _mm256_extracti128_si256(v, 1);
        return _mm_xor_si128(
            _mm_xor_si128(second, _mm_clmulepi64_si128(first, multipliers, 0x00)), _mm_clmulepi64_si128(first, multipliers, 0x11));
    }
};

#pragma clang attribute pop

#pragma clang attribute push(__attribute__((target("avx512bw,avx512vl,vpclmulqdq,pclmul"))), apply_to = function)

struct CRC32Vector512
{
    using Type = __m512i;
    static constexpr size_t SIZE = 64;

    ALWAYS_INLINE static Type load(const UInt8 * p) { return _mm512_loadu_si512(p); }
    ALWAYS_INLINE static Type zero() { return _mm512_setzero_si512(); }

    ALWAYS_INLINE static Type xorRegister(Type v, UInt32 crc)
    {
        return _mm512_xor_si512(v, _mm512_zextsi128_si512(_mm_cvtsi32_si128(static_cast<int>(crc))));
    }

    template <typename C, size_t BITS>
    ALWAYS_INLINE static Type multipliers()
    {
        static constexpr FoldMultipliers m = foldMultipliers<C>(BITS);
        return _mm512_broadcast_i32x4(makeVector(m.low, m.high));
    }

    /// The ternary logic instruction with this table is the XOR of three vectors.
    ALWAYS_INLINE static Type fold(Type v, Type data, Type multipliers)
    {
        return _mm512_ternarylogic_epi64(
            data, _mm512_clmulepi64_epi128(v, multipliers, 0x00), _mm512_clmulepi64_epi128(v, multipliers, 0x11), 0x96);
    }

    /// The first half is moved to the place of the second one, and then the same with the halves of the result.
    template <typename C>
    ALWAYS_INLINE static __m128i foldTo128(Type v)
    {
        static constexpr FoldMultipliers m256 = foldMultipliers<C>(256);
        const __m256i multipliers256 = _mm256_broadcastsi128_si256(makeVector(m256.low, m256.high));
        const __m256i first = _mm512_castsi512_si256(v);
        const __m256i second = _mm512_extracti64x4_epi64(v, 1);
        const __m256i half = _mm256_ternarylogic_epi64(
            second, _mm256_clmulepi64_epi128(first, multipliers256, 0x00), _mm256_clmulepi64_epi128(first, multipliers256, 0x11), 0x96);

        static constexpr FoldMultipliers m128 = foldMultipliers<C>(128);
        const __m128i multipliers128 = makeVector(m128.low, m128.high);
        const __m128i low = _mm256_castsi256_si128(half);
        const __m128i high = _mm256_extracti128_si256(half, 1);
        return _mm_ternarylogic_epi64(
            high, _mm_clmulepi64_si128(low, multipliers128, 0x00), _mm_clmulepi64_si128(low, multipliers128, 0x11), 0x96);
    }
};

#pragma clang attribute pop

/** The algorithm is written once and is compiled for every size of vectors, each time with the instruction set
  * of that size: `V` is the type with the operations. A template cannot do that, because the instruction set
  * is an attribute of a function, and it cannot depend on a template parameter. The code is the argument of a macro.
  */
#define DEFLATE_CRC32_FOLDING(...) \
    DEFLATE_CRC32_FOLDING_128(__VA_ARGS__) \
    namespace CRC32Tier256 \
    { \
    _Pragma("clang attribute push(__attribute__((target(\"avx2,vpclmulqdq,pclmul\"))), apply_to = function)") \
    using V = CRC32Vector256; \
    __VA_ARGS__ \
    _Pragma("clang attribute pop") \
    } \
    namespace CRC32Tier512 \
    { \
    _Pragma("clang attribute push(__attribute__((target(\"avx512bw,avx512vl,vpclmulqdq,pclmul\"))), apply_to = function)") \
    using V = CRC32Vector512; \
    __VA_ARGS__ \
    _Pragma("clang attribute pop") \
    }

#if defined(__PCLMUL__) && defined(__SSE4_1__)
#    define DEFLATE_CRC32_FOLDING_128(...) \
        namespace CRC32Tier128 \
        { \
        using V = CRC32Vector128; \
        __VA_ARGS__ \
        }
#else
#    define DEFLATE_CRC32_FOLDING_128(...)
#endif

DEFLATE_CRC32_FOLDING(

ALWAYS_INLINE __m128i load128(const UInt8 * p)
{
    return _mm_loadu_si128(reinterpret_cast<const __m128i *>(p));
}

/// `v` moved forward by 128 bits and XORed with `data`.
ALWAYS_INLINE __m128i fold128(__m128i v, __m128i data, __m128i multipliers)
{
    return _mm_xor_si128(_mm_xor_si128(data, _mm_clmulepi64_si128(v, multipliers, 0x00)), _mm_clmulepi64_si128(v, multipliers, 0x11));
}

/** `v` is followed by 1 to 15 bytes of the data. These 17 to 31 bytes are split differently: the first `size` bytes
  * of `v`, as a vector that begins with zeros, and the last 16 bytes: the rest of `v` and the data.
  * The first is moved to the place of the second. The data is loaded together with the bytes before it,
  * which are a part of the input: there are at least 16 of them.
  */
ALWAYS_INLINE __m128i foldPartial(__m128i v, const UInt8 * p, size_t size, __m128i multipliers)
{
    const __m128i to_end = load128(reinterpret_cast<const UInt8 *>(&CRC32_SHIFTS[size]));
    const __m128i to_beginning = load128(reinterpret_cast<const UInt8 *>(&CRC32_SHIFTS[16 + size]));
    const __m128i first = _mm_shuffle_epi8(v, to_end);
    const __m128i last = _mm_blendv_epi8(_mm_shuffle_epi8(v, to_beginning), load128(p + size - 16), to_beginning);
    return fold128(first, last, multipliers);
}

/** The register after the message that is congruent to the vector, starting from the zero register:
  * v(x) * x^32 mod P. First, the low half (the higher terms) is multiplied by x^64 mod P, which gives 96 bits
  * that stand 64 bits further: the vector becomes 96 bits that are congruent to v(x) * x^64 after a shift by 32 bits.
  * Then the Barrett reduction: the quotient of the division of the higher 64 bits by P is their product
  * with floor(x^95 / P) without its lower 63 bits, and the remainder is the lower 32 bits of the product
  * of the quotient and P, plus the lower 32 bits of the vector.
  */
template <typename C>
ALWAYS_INLINE UInt32 reduce128(__m128i v, __m128i multipliers)
{
    const __m128i barrett = makeVector(CRC32_BARRETT_QUOTIENT<C>, CRC32_POLYNOMIAL_WITH_X32<C>);
    v = _mm_xor_si128(_mm_clmulepi64_si128(v, multipliers, 0x10), _mm_srli_si128(v, 8));
    const __m128i quotient = _mm_clmulepi64_si128(v, barrett, 0x00);
    v = _mm_xor_si128(v, _mm_clmulepi64_si128(quotient, barrett, 0x10));
    return static_cast<UInt32>(_mm_extract_epi32(v, 2));
}

/// The size is 16 or more. Takes and returns the register.
template <typename C>
UInt32 crc32Folding(UInt32 crc, const UInt8 * p, size_t size)
{
    constexpr size_t N = V::SIZE;
    constexpr size_t BITS = 8 * N;

    /// Loads of long inputs are aligned: a load of a whole cache line that is not aligned always touches two lines.
    /// The beginning is done separately: it is too short for a recursion.
    if (size >= 65536 && reinterpret_cast<uintptr_t>(p) % N)
    {
        const size_t head = N + (N - reinterpret_cast<uintptr_t>(p) % N);
        crc = crc32Folding<C>(crc, p, head);
        p += head;
        size -= head;
    }

    static constexpr FoldMultipliers m128 = foldMultipliers<C>(128);
    const __m128i multipliers128 = makeVector(m128.low, m128.high);

    __m128i x;
    if (size >= N)
    {
        /// The register is added to the first four bytes of the message.
        V::Type v0 = V::xorRegister(V::load(p), crc);
        V::Type v1 = V::zero();
        V::Type v2 = V::zero();
        V::Type v3 = V::zero();
        size_t vectors = 1;

        if (size >= 8 * N)
        {
            v1 = V::load(p + N);
            v2 = V::load(p + 2 * N);
            v3 = V::load(p + 3 * N);
            V::Type v4 = V::load(p + 4 * N);
            V::Type v5 = V::load(p + 5 * N);
            V::Type v6 = V::load(p + 6 * N);
            V::Type v7 = V::load(p + 7 * N);
            p += 8 * N;
            size -= 8 * N;

            const V::Type multipliers8 = V::multipliers<C, 8 * BITS>();
            for (; size >= 8 * N; p += 8 * N, size -= 8 * N)
            {
                v0 = V::fold(v0, V::load(p), multipliers8);
                v1 = V::fold(v1, V::load(p + N), multipliers8);
                v2 = V::fold(v2, V::load(p + 2 * N), multipliers8);
                v3 = V::fold(v3, V::load(p + 3 * N), multipliers8);
                v4 = V::fold(v4, V::load(p + 4 * N), multipliers8);
                v5 = V::fold(v5, V::load(p + 5 * N), multipliers8);
                v6 = V::fold(v6, V::load(p + 6 * N), multipliers8);
                v7 = V::fold(v7, V::load(p + 7 * N), multipliers8);
            }

            const V::Type multipliers4 = V::multipliers<C, 4 * BITS>();
            v0 = V::fold(v0, v4, multipliers4);
            v1 = V::fold(v1, v5, multipliers4);
            v2 = V::fold(v2, v6, multipliers4);
            v3 = V::fold(v3, v7, multipliers4);
            if (size >= 4 * N)
            {
                v0 = V::fold(v0, V::load(p), multipliers4);
                v1 = V::fold(v1, V::load(p + N), multipliers4);
                v2 = V::fold(v2, V::load(p + 2 * N), multipliers4);
                v3 = V::fold(v3, V::load(p + 3 * N), multipliers4);
                p += 4 * N;
                size -= 4 * N;
            }
            vectors = 4;
        }
        else if (size >= 4 * N)
        {
            v1 = V::load(p + N);
            v2 = V::load(p + 2 * N);
            v3 = V::load(p + 3 * N);
            p += 4 * N;
            size -= 4 * N;
            vectors = 4;
        }
        else if (size >= 2 * N)
        {
            v1 = V::load(p + N);
            p += 2 * N;
            size -= 2 * N;
            vectors = 2;
        }
        else
        {
            p += N;
            size -= N;
        }

        if (vectors == 4)
        {
            const V::Type multipliers2 = V::multipliers<C, 2 * BITS>();
            v0 = V::fold(v0, v2, multipliers2);
            v1 = V::fold(v1, v3, multipliers2);
            if (size >= 2 * N)
            {
                v0 = V::fold(v0, V::load(p), multipliers2);
                v1 = V::fold(v1, V::load(p + N), multipliers2);
                p += 2 * N;
                size -= 2 * N;
            }
            vectors = 2;
        }
        if (vectors == 2)
        {
            const V::Type multipliers1 = V::multipliers<C, BITS>();
            v0 = V::fold(v0, v1, multipliers1);
            if (size >= N)
            {
                v0 = V::fold(v0, V::load(p), multipliers1);
                p += N;
                size -= N;
            }
        }
        x = V::foldTo128<C>(v0);
    }
    else
    {
        /// Less than a vector of this size: the same with 128-bit vectors.
        x = _mm_xor_si128(load128(p), _mm_cvtsi32_si128(static_cast<int>(crc)));
        p += 16;
        size -= 16;
    }

    for (; size >= 16; p += 16, size -= 16)
        x = fold128(x, load128(p), multipliers128);
    if (size)
        x = foldPartial(x, p, size, multipliers128);
    return reduce128<C>(x, multipliers128);
}

)

#if defined(__SSE4_2__)

/// The CRC32 instructions of SSE 4.2 (`_mm_crc32_u64` is `crc32q`), which are for CRC32C only, one after another.
/// They have no vector form, so there is no other way to use them.
ALWAYS_INLINE UInt32 crc32cSerial(UInt32 crc, const UInt8 * p, size_t size)
{
    UInt64 crc64 = crc;
    for (; size >= 8; p += 8, size -= 8)
        crc64 = _mm_crc32_u64(crc64, unalignedLoadLittleEndian<UInt64>(p));
    UInt32 res = static_cast<UInt32>(crc64);
    if (size & 4)
    {
        res = _mm_crc32_u32(res, unalignedLoadLittleEndian<UInt32>(p));
        p += 4;
    }
    if (size & 2)
    {
        res = _mm_crc32_u16(res, unalignedLoadLittleEndian<UInt16>(p));
        p += 2;
    }
    if (size & 1)
        res = _mm_crc32_u8(res, unalignedLoad<UInt8>(p));
    return res;
}

#endif

/// Without the folding: the CRC32 instructions where they exist, and the tables otherwise. Takes and returns the register.
template <typename C>
ALWAYS_INLINE UInt32 crc32WithoutFolding(UInt32 crc, const UInt8 * p, size_t size)
{
#if defined(__SSE4_2__)
    if constexpr (std::is_same_v<C, CRC32C>)
        return crc32cSerial(crc, p, size);
#endif
    return crc32Portable<C>(crc, p, size);
}

/// The size from which the folding is faster. A chain of the CRC32 instructions takes 8 bytes in 3 cycles, and the
/// instructions of independent calls overlap, which is faster than the folding with its reduction for short inputs.
/// This size is found by measurement on Sapphire Rapids, for both dependent and independent calls.
template <typename C>
constexpr size_t MIN_SIZE_FOR_FOLDING = std::is_same_v<C, CRC32C> ? 192 : 16;

/// Whether the CPU has the wider folding. As `has_eor3` on AArch64, it is checked once, at the start of the program,
/// so that the code for short inputs, which is inlined, does not keep its arguments over a call: a checksum that is
/// calculated before that (in the initialization of another translation unit) is calculated with the narrower folding
/// or the tables.
const bool has_folding_512 = CPUFeatures::instance().vpclmulqdq && CPUFeatures::instance().avx512;
const bool has_folding_256 = CPUFeatures::instance().vpclmulqdq && CPUFeatures::instance().avx2;

/// Takes and returns the checksum, not the register. The wider folding is marked as unlikely only for the layout:
/// it takes much longer than a taken branch, and the code without it, for the CPUs without it, is then a straight line.
template <typename C>
ALWAYS_INLINE UInt32 crc32Impl(UInt32 crc, const UInt8 * p, size_t size)
{
    if (size < MIN_SIZE_FOR_FOLDING<C>)
        return ~crc32WithoutFolding<C>(~crc, p, size);
    if (has_folding_512) [[unlikely]]
        return ~CRC32Tier512::crc32Folding<C>(~crc, p, size);
    if (has_folding_256) [[unlikely]]
        return ~CRC32Tier256::crc32Folding<C>(~crc, p, size);
#if defined(__PCLMUL__) && defined(__SSE4_1__)
    return ~CRC32Tier128::crc32Folding<C>(~crc, p, size);
#else
    return ~crc32WithoutFolding<C>(~crc, p, size);
#endif
}

#else

template <typename C>
ALWAYS_INLINE UInt32 crc32Impl(UInt32 crc, const UInt8 * p, size_t size)
{
    return ~crc32Portable<C>(~crc, p, size);
}

#endif


/** Adler-32 is two sums modulo 65521: s1 is one plus the sum of the bytes, and s2 is the sum of the values of s1
  * after every byte. The checksum is (s2 << 16) | s1. Over n bytes d[0] ... d[n - 1], s1 grows by the sum of d[i],
  * and s2 grows by n * s1 + the sum of (n - i) * d[i]: the bytes are weighted by their distances from the end.
  */

/// The largest prime number below 2^16.
constexpr UInt32 ADLER32_BASE = 65521;

/// The largest n such that 255 * n * (n + 1) / 2 + (n + 1) * (2^16 - 1) < 2^32:
/// the sums of that many bytes do not overflow 32 bits, so the modulo can wait.
constexpr size_t ADLER32_MAX_CHUNK = 5552;

/** The plain loop, for the sizes that do not need the modulo in the middle.
  * The sums over the data are separate from the previous checksum, so a chain of calls on small pieces
  * waits only for the last steps, not for the loop.
  */
ALWAYS_INLINE UInt32 adler32Bytes(UInt32 adler, const UInt8 * p, size_t size)
{
    UInt32 sum = 0;
    UInt32 weighted_sum = 0;
    for (size_t i = 0; i < size; ++i)
    {
        sum += static_cast<UInt32>(p[i]);
        weighted_sum += sum;
    }
    const UInt32 s1 = adler & 0xFFFF;
    const UInt32 s2 = (adler >> 16) + s1 * static_cast<UInt32>(size) + weighted_sum;
    return ((s2 % ADLER32_BASE) << 16) | ((s1 + sum) % ADLER32_BASE);
}

/// The same by the definition, for a few bytes: the chain through the sums is then shorter than through a multiplication.
[[maybe_unused]] ALWAYS_INLINE UInt32 adler32FewBytes(UInt32 adler, const UInt8 * p, size_t size)
{
    UInt32 s1 = adler & 0xFFFF;
    UInt32 s2 = adler >> 16;
    for (size_t i = 0; i < size; ++i)
    {
        s1 += static_cast<UInt32>(p[i]);
        s2 += s1;
    }
    return ((s2 % ADLER32_BASE) << 16) | (s1 % ADLER32_BASE);
}

[[maybe_unused]] UInt32 adler32Portable(UInt32 adler, const UInt8 * p, size_t size)
{
    for (; size > ADLER32_MAX_CHUNK; p += ADLER32_MAX_CHUNK, size -= ADLER32_MAX_CHUNK)
        adler = adler32Bytes(adler, p, ADLER32_MAX_CHUNK);
    return adler32Bytes(adler, p, size);
}


#if CH_SIMD_ARM && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__

/** The implementation for AArch64 with NEON.
  *
  * Both sums are sums of products: of the bytes with ones and with the weights. The dot product instruction (UDOT)
  * multiplies 16 bytes of the data by 16 constant bytes and adds the products to four 32-bit sums, so 16 bytes
  * of the data cost two instructions, and the modulo is taken once per several kilobytes.
  * The same approach is used in libdeflate (and, with different instructions, in Chromium's zlib and in zlib-ng).
  *
  * The weights are 8-bit, so they count from the end of a block of up to 255 bytes. A sum of the values of s1
  * before every block is kept as well: multiplied by the size of a block, it is what the blocks add to s2
  * across each other. The inputs that fit in one block take the weights that count from the end of the input.
  */

/** ADLER32_WEIGHTS[i] = 255 - i: the weights of the bytes of a piece that ends 255 - i bytes later.
  * A piece of n bytes that ends the data takes the weights from the index (255 - n).
  * The zeros after the end are for a piece at the beginning, whose vector is not full.
  */
constexpr size_t ADLER32_MAX_WEIGHT = 255;

alignas(16) constexpr auto ADLER32_WEIGHTS = []
{
    std::array<uint8_t, ADLER32_MAX_WEIGHT + 16> weights{};
    for (size_t i = 0; i < ADLER32_MAX_WEIGHT; ++i)
        weights[i] = static_cast<uint8_t>(ADLER32_MAX_WEIGHT - i);
    return weights;
}();

/// A load at the index n gives a mask of the last n bytes of a vector, and at the index (32 - n), of the first n bytes.
alignas(16) constexpr auto ADLER32_MASKS = []
{
    std::array<uint8_t, 48> masks{};
    for (size_t i = 16; i < 32; ++i)
        masks[i] = 0xFF;
    return masks;
}();

/// `sums` plus the sums of the products of the bytes in groups of four.
ALWAYS_INLINE uint32x4_t addDotProduct(uint32x4_t sums, uint8x16_t data, uint8x16_t weights)
{
#if defined(__ARM_FEATURE_DOTPROD)
    return vdotq_u32(sums, data, weights);
#else
    /// The products fit in 16 bits: 255 * 255.
    const uint16x8_t low = vmull_u8(vget_low_u8(data), vget_low_u8(weights));
    const uint16x8_t high = vmull_high_u8(data, weights);
    return vpadalq_u16(vpadalq_u16(sums, low), high);
#endif
}

ALWAYS_INLINE uint8x16_t loadBytes(const void * p)
{
    return vld1q_u8(static_cast<const uint8_t *>(p));
}

/** The sums over a piece of the data: `s1` of the bytes, `s2` of the bytes with the weights that are the distances
  * to the end of the piece. Each is kept in four vectors of four parts, because a dot product instruction
  * waits for the previous one that adds to the same vector.
  */
struct AdlerSums
{
    uint32x4_t s1[4] = {vdupq_n_u32(0), vdupq_n_u32(0), vdupq_n_u32(0), vdupq_n_u32(0)};
    uint32x4_t s2[4] = {vdupq_n_u32(0), vdupq_n_u32(0), vdupq_n_u32(0), vdupq_n_u32(0)};
};

/** Adds a piece of the data to the sums. The weights of its bytes are their distances to the place that is `distance`
  * bytes after its beginning, which is not more than `ADLER32_MAX_WEIGHT`.
  * The last bytes that are not a whole vector are done in one of two ways.
  * If the piece ends the data (`AT_END`), nothing can be read after it, so the last vector of the data is taken
  * without the bytes that are counted already: there must be at least 16 bytes of the data before the end,
  * and `distance` must be the size of the piece.
  * Otherwise there must be at least 16 bytes of the data after the piece: the vector that begins with its last bytes
  * is taken without the bytes after them.
  */
template <bool AT_END>
ALWAYS_INLINE void adler32AddPiece(AdlerSums & sums, const UInt8 * p, size_t size, size_t distance)
{
    const uint8x16_t ones = vdupq_n_u8(1);
    const uint8_t * weights = &ADLER32_WEIGHTS[ADLER32_MAX_WEIGHT - distance];
    /// The vector number j of the piece goes to the sums number (j mod 4).
    const auto add = [&](size_t offset, size_t j) ALWAYS_INLINE
    {
        const uint8x16_t data = loadBytes(p + offset);
        sums.s1[j] = addDotProduct(sums.s1[j], data, ones);
        sums.s2[j] = addDotProduct(sums.s2[j], data, loadBytes(weights + offset));
    };

    size_t i = 0;
    for (; i + 64 <= size; i += 64)
    {
        add(i, 0);
        add(i + 16, 1);
        add(i + 32, 2);
        add(i + 48, 3);
    }
    if (i + 16 <= size)
    {
        add(i, 0);
        i += 16;
        if (i + 16 <= size)
        {
            add(i, 1);
            i += 16;
            if (i + 16 <= size)
            {
                add(i, 2);
                i += 16;
            }
        }
    }
    if (i < size)
    {
        /// The vector that holds the rest: the one that ends the piece (it may begin before the piece),
        /// or the one that begins with the rest.
        const size_t rest = size - i;
        const UInt8 * rest_data = AT_END ? p + size - 16 : p + i;
        const uint8_t * rest_weights = AT_END ? weights + size - 16 : weights + i;
        const uint8_t * mask = AT_END ? &ADLER32_MASKS[rest] : &ADLER32_MASKS[32 - rest];
        const uint8x16_t data = vandq_u8(loadBytes(rest_data), loadBytes(mask));
        sums.s1[3] = addDotProduct(sums.s1[3], data, ones);
        sums.s2[3] = addDotProduct(sums.s2[3], data, loadBytes(rest_weights));
    }
}

/// The checksum from the scalar parts of the sums and the sums over the data.
ALWAYS_INLINE UInt32 adler32Finish(UInt32 s1, UInt32 s2, const AdlerSums & sums)
{
    s1 += vaddvq_u32(vaddq_u32(vaddq_u32(sums.s1[0], sums.s1[1]), vaddq_u32(sums.s1[2], sums.s1[3])));
    s2 += vaddvq_u32(vaddq_u32(vaddq_u32(sums.s2[0], sums.s2[1]), vaddq_u32(sums.s2[2], sums.s2[3])));
    return ((s2 % ADLER32_BASE) << 16) | (s1 % ADLER32_BASE);
}

/** The size is from 8 to 15. The halves of a vector are loaded separately: the second one ends where the input does,
  * and its bytes that are in the first half as well are dropped.
  */
ALWAYS_INLINE UInt32 adler32Tiny(UInt32 adler, const UInt8 * p, size_t size)
{
    const uint8x8_t first = vld1_u8(reinterpret_cast<const uint8_t *>(p));
    const uint8x8_t second = vand_u8(vld1_u8(reinterpret_cast<const uint8_t *>(p + size - 8)), vld1_u8(&ADLER32_MASKS[size]));
    const uint8x16_t data = vcombine_u8(first, second);
    const uint8x16_t weights
        = vcombine_u8(vld1_u8(&ADLER32_WEIGHTS[ADLER32_MAX_WEIGHT - size]), vld1_u8(&ADLER32_WEIGHTS[ADLER32_MAX_WEIGHT - 8]));
    const UInt32 sum = vaddvq_u32(addDotProduct(vdupq_n_u32(0), data, vdupq_n_u8(1)));
    const UInt32 weighted_sum = vaddvq_u32(addDotProduct(vdupq_n_u32(0), data, weights));
    const UInt32 s1 = adler & 0xFFFF;
    const UInt32 s2 = (adler >> 16) + s1 * static_cast<UInt32>(size) + weighted_sum;
    return ((s2 % ADLER32_BASE) << 16) | ((s1 + sum) % ADLER32_BASE);
}

/// The size is from 16 to `ADLER32_MAX_WEIGHT`.
NO_INLINE UInt32 adler32Short(UInt32 adler, const UInt8 * p, size_t size)
{
    const UInt32 s1 = adler & 0xFFFF;
    const UInt32 s2 = (adler >> 16) + s1 * static_cast<UInt32>(size);
    AdlerSums sums;
    adler32AddPiece<true>(sums, p, size, size);
    return adler32Finish(s1, s2, sums);
}

/** The loop of longer inputs takes blocks of several vectors. The largest block that the 8-bit weights allow is
  * the best for a long input: there is less work for the sums before the blocks. A shorter block is better for
  * a shorter input: less of it is left for what is not a block, and there are fewer weights to load.
  * The sizes are found by measurement on Neoverse V2.
  */
constexpr size_t ADLER32_LARGE_BLOCK_VECTORS = 15;
constexpr size_t ADLER32_SMALL_BLOCK_VECTORS = 8;
constexpr size_t ADLER32_MIN_SIZE_FOR_LARGE_BLOCKS = 1536;

/// What is before the blocks of an input of a medium size is done as a piece from this many bytes.
constexpr size_t ADLER32_MIN_PIECE = 4;

/// The weights of a block of `BLOCK_VECTORS` vectors. The address is hidden from the optimizer by the empty assembly,
/// so that it loads them through one register instead of computing the address of every vector.
template <size_t BLOCK_VECTORS>
ALWAYS_INLINE void adler32LoadBlockWeights(uint8x16_t * weights)
{
    static_assert(16 * BLOCK_VECTORS <= ADLER32_MAX_WEIGHT);
    const uint8_t * block_weights = &ADLER32_WEIGHTS[ADLER32_MAX_WEIGHT - 16 * BLOCK_VECTORS];
    __asm__("" : "+r"(block_weights));
    for (size_t i = 0; i < BLOCK_VECTORS; ++i)
        weights[i] = loadBytes(block_weights + 16 * i);
}

/// Up to this size, the sums do not overflow, so the modulo is not taken in the middle.
static_assert(ADLER32_MIN_SIZE_FOR_LARGE_BLOCKS <= ADLER32_MAX_CHUNK);

/** The size is from above `ADLER32_MAX_WEIGHT` to `ADLER32_MIN_SIZE_FOR_LARGE_BLOCKS`: small blocks, and nothing else
  * in the loop. What is not a whole number of blocks goes first: nothing is before it but the initial values,
  * so nothing has to be multiplied by its size, and nothing is left after the loop. If it is half a block or more,
  * that half takes the last weights of a block, which are in the registers already, and what is before it is a piece,
  * or, if it is just a few bytes, they are added by the definition.
  * The loads are not aligned: at these sizes, it is cheaper than to deal with one more piece.
  */
NO_INLINE UInt32 adler32Medium(UInt32 adler, const UInt8 * p, size_t size)
{
    constexpr size_t block = 16 * ADLER32_SMALL_BLOCK_VECTORS;
    constexpr size_t half_block = block / 2;
    constexpr size_t half_block_vectors = ADLER32_SMALL_BLOCK_VECTORS / 2;
    static_assert(ADLER32_SMALL_BLOCK_VECTORS == 8);

    UInt32 s1 = adler & 0xFFFF;
    UInt32 s2 = adler >> 16;
    const uint8x16_t ones = vdupq_n_u8(1);

    uint8x16_t weights[ADLER32_SMALL_BLOCK_VECTORS];
    adler32LoadBlockWeights<ADLER32_SMALL_BLOCK_VECTORS>(weights);

    AdlerSums sums;
    /// The vector number i of a block goes to the sums number (i mod 4).
    const auto add = [&](size_t offset, size_t i) ALWAYS_INLINE
    {
        const uint8x16_t data = loadBytes(p + offset);
        sums.s1[i % 4] = addDotProduct(sums.s1[i % 4], data, ones);
        sums.s2[i % 4] = addDotProduct(sums.s2[i % 4], data, weights[i]);
    };

    const size_t front = size % block;
    const size_t front_piece = front % half_block;
    if (front_piece)
    {
        if (front_piece < ADLER32_MIN_PIECE)
        {
            /// A few bytes are cheaper by the definition than as a piece.
            for (size_t i = 0; i < front_piece; ++i)
            {
                s1 += static_cast<UInt32>(p[i]);
                s2 += s1;
            }
            size -= front_piece;
        }
        else
            adler32AddPiece<false>(sums, p, front_piece, front);
        p += front_piece;
    }
    /// What the initial values, with these few bytes, add to s2 across the rest of the input.
    s2 += s1 * static_cast<UInt32>(size);
    if (front >= half_block)
    {
        for (size_t i = half_block_vectors; i < ADLER32_SMALL_BLOCK_VECTORS; ++i)
            add(16 * (i - half_block_vectors), i);
        p += half_block;
    }

    /** Every block adds to the sums, and the weights count from the end of the block. So the sum of the values
      * of s1 before every block is kept as well: multiplied by the size of a block, it is what the data
      * adds to s2 across the blocks after it.
      */
    uint32x4_t previous = vdupq_n_u32(0);
    for (size_t blocks = size / block; blocks; --blocks, p += block)
    {
        previous = vaddq_u32(previous, vaddq_u32(vaddq_u32(sums.s1[0], sums.s1[1]), vaddq_u32(sums.s1[2], sums.s1[3])));
        for (size_t i = 0; i < ADLER32_SMALL_BLOCK_VECTORS; ++i)
            add(16 * i, i);
    }
    sums.s2[0] = vmlaq_n_u32(sums.s2[0], previous, block);

    return adler32Finish(s1, s2, sums);
}

/// The size is from `ADLER32_MIN_SIZE_FOR_LARGE_BLOCKS`.
NO_INLINE UInt32 adler32Long(UInt32 adler, const UInt8 * p, size_t size)
{
    constexpr UInt32 block = 16 * ADLER32_LARGE_BLOCK_VECTORS;

    /// The blocks between two modulo operations, so that the sums do not overflow together with what
    /// is before and after the blocks: less than 16 bytes for the alignment and less than a block.
    constexpr size_t max_blocks = (ADLER32_MAX_CHUNK - 15 - (block - 1)) / block;

    UInt32 s1 = adler & 0xFFFF;
    UInt32 s2 = adler >> 16;
    const uint8x16_t ones = vdupq_n_u8(1);

    /// The loads of a long input are aligned: a vector load that is not aligned takes two loads on Neoverse V2.
    /// The bytes before that are the first bytes of a vector, with the weights that count from the last of them.
    const size_t head = (16 - reinterpret_cast<uintptr_t>(p) % 16) % 16;
    if (head)
    {
        const uint8x16_t data = vandq_u8(loadBytes(p), loadBytes(&ADLER32_MASKS[32 - head]));
        s2 += s1 * static_cast<UInt32>(head)
            + vaddvq_u32(addDotProduct(vdupq_n_u32(0), data, loadBytes(&ADLER32_WEIGHTS[ADLER32_MAX_WEIGHT - head])));
        s1 += vaddvq_u32(addDotProduct(vdupq_n_u32(0), data, ones));
        p += head;
        size -= head;
    }

    uint8x16_t weights[ADLER32_LARGE_BLOCK_VECTORS];
    adler32LoadBlockWeights<ADLER32_LARGE_BLOCK_VECTORS>(weights);

    while (true)
    {
        size_t blocks = std::min(size / block, max_blocks);
        size -= block * blocks;
        const bool last = size < block;
        s2 += s1 * static_cast<UInt32>(block * blocks + (last ? size : 0));

        /// The sums of the values of s1 before every block: see above.
        AdlerSums sums;
        uint32x4_t previous[4] = {vdupq_n_u32(0), vdupq_n_u32(0), vdupq_n_u32(0), vdupq_n_u32(0)};
        for (; blocks; --blocks, p += block)
        {
            for (size_t i = 0; i < 4; ++i)
                previous[i] = vaddq_u32(previous[i], sums.s1[i]);
            for (size_t i = 0; i < ADLER32_LARGE_BLOCK_VECTORS; ++i)
            {
                const uint8x16_t data = loadBytes(p + 16 * i);
                sums.s1[i % 4] = addDotProduct(sums.s1[i % 4], data, ones);
                sums.s2[i % 4] = addDotProduct(sums.s2[i % 4], data, weights[i]);
            }
        }
        sums.s2[0] = vmlaq_n_u32(sums.s2[0], vaddq_u32(previous[0], previous[1]), block);
        sums.s2[1] = vmlaq_n_u32(sums.s2[1], vaddq_u32(previous[2], previous[3]), block);

        if (last && size)
        {
            /// The sums of the blocks are now `size` bytes further from the end.
            for (size_t i = 0; i < 4; ++i)
                sums.s2[i] = vmlaq_n_u32(sums.s2[i], sums.s1[i], static_cast<UInt32>(size));
            adler32AddPiece<true>(sums, p, size, size);
        }

        const UInt32 result = adler32Finish(s1, s2, sums);
        if (last)
            return result;
        s1 = result & 0xFFFF;
        s2 = result >> 16;
    }
}

ALWAYS_INLINE UInt32 adler32Impl(UInt32 adler, const UInt8 * p, size_t size)
{
    /** The order of the checks is for the medium sizes, which have the least to spare: they are found first.
      * The hints are for the shortest inputs, where every taken branch counts: their code is placed right after
      * the checks, so they do not jump.
      */
    if (unlikely(size > ADLER32_MAX_WEIGHT))
    {
        if (size < ADLER32_MIN_SIZE_FOR_LARGE_BLOCKS)
            return adler32Medium(adler, p, size);
        return adler32Long(adler, p, size);
    }
    if (unlikely(size >= 16))
        return adler32Short(adler, p, size);
    if (unlikely(size >= 8))
        return adler32Tiny(adler, p, size);
    return adler32FewBytes(adler, p, size);
}

#elif defined(__x86_64__)

/** The implementation for x86-64.
  *
  * Both sums are sums of products: of the bytes with ones and with the weights. A vector of the data gives its part
  * of each sum with two or three instructions: PSADBW (the sum of the bytes) and PMADDUBSW with PMADDWD (the sum
  * of the products), or VPDPBUSD (the dot product, which does either) if the CPU has it. The modulo is taken once
  * per several kilobytes. The same approach is used in Chromium's zlib, zlib-ng and libdeflate.
  *
  * The weights are 8-bit, so they count from the end of a vector: N ... 1. The sums of four vectors in a row are
  * kept separately, because a dot product instruction waits for the previous one that adds to the same vector,
  * and the sum of the values of s1 before every four vectors is kept as well: multiplied by the size of four
  * vectors, it is what they add to s2 across each other.
  *
  * The code is compiled for the vectors of 128, 256 and 512 bits, and for the wider ones also with VPDPBUSD.
  * The first is the baseline of the build, and the others are chosen at runtime.
  */

/// The weights of the bytes of a vector of N bytes are the last N of these: N ... 1.
alignas(64) constexpr auto ADLER32_WEIGHTS = []
{
    std::array<uint8_t, 64> weights{};
    for (size_t i = 0; i < 64; ++i)
        weights[i] = static_cast<uint8_t>(64 - i);
    return weights;
}();

/// A load at the index n gives a mask of the last n bytes of a vector of 64 bytes. For a vector of N bytes,
/// the index is (64 - N + n).
alignas(64) constexpr auto ADLER32_MASKS = []
{
    std::array<uint8_t, 128> masks{};
    for (size_t i = 64; i < 128; ++i)
        masks[i] = 0xFF;
    return masks;
}();

/// The operations on the vectors of each kind: `addSum` adds the sums of the bytes to 32-bit sums in a vector,
/// and `addWeightedSum` does the same with the products of the bytes and the weights.
#if defined(__SSSE3__) && defined(__SSE4_1__)

struct AdlerVector128
{
    using Type = __m128i;
    static constexpr size_t SIZE = 16;
    static constexpr int LOG2_SIZE = 4;

    ALWAYS_INLINE static Type load(const void * p) { return _mm_loadu_si128(static_cast<const __m128i *>(p)); }
    ALWAYS_INLINE static Type zero() { return _mm_setzero_si128(); }
    ALWAYS_INLINE static Type add(Type a, Type b) { return _mm_add_epi32(a, b); }
    ALWAYS_INLINE static Type bitAnd(Type a, Type b) { return _mm_and_si128(a, b); }
    ALWAYS_INLINE static Type shiftLeft(Type v, int bits) { return _mm_slli_epi32(v, bits); }
    ALWAYS_INLINE static Type multiply(Type v, UInt32 n) { return _mm_mullo_epi32(v, _mm_set1_epi32(static_cast<int>(n))); }

    ALWAYS_INLINE static Type addSum(Type sums, Type data) { return _mm_add_epi32(sums, _mm_sad_epu8(data, _mm_setzero_si128())); }

    /// The products of the pairs of bytes are added in 16 bits, without overflow: 255 * (64 + 63).
    ALWAYS_INLINE static Type addWeightedSum(Type sums, Type data, Type weights)
    {
        return _mm_add_epi32(sums, _mm_madd_epi16(_mm_maddubs_epi16(data, weights), _mm_set1_epi16(1)));
    }

    /// The sum of the 32-bit parts.
    ALWAYS_INLINE static UInt32 sum(Type v)
    {
        v = _mm_add_epi32(v, _mm_shuffle_epi32(v, 0x4E));
        v = _mm_add_epi32(v, _mm_shuffle_epi32(v, 0xB1));
        return static_cast<UInt32>(_mm_cvtsi128_si32(v));
    }
};

/** The size is from 8 to 15. The halves of a vector are loaded separately: the second one ends where the input does,
  * and its bytes that are in the first half as well are dropped.
  */
ALWAYS_INLINE UInt32 adler32Tiny(UInt32 adler, const UInt8 * p, size_t size)
{
    const auto load_half = [](const void * address) ALWAYS_INLINE { return _mm_loadl_epi64(static_cast<const __m128i *>(address)); };
    const __m128i first = load_half(p);
    const __m128i second = _mm_and_si128(load_half(p + size - 8), load_half(&ADLER32_MASKS[64 - 16 + size]));
    const __m128i data = _mm_unpacklo_epi64(first, second);
    const __m128i weights = _mm_unpacklo_epi64(load_half(&ADLER32_WEIGHTS[64 - size]), load_half(&ADLER32_WEIGHTS[64 - 8]));
    const UInt32 sum = AdlerVector128::sum(AdlerVector128::addSum(_mm_setzero_si128(), data));
    const UInt32 weighted_sum = AdlerVector128::sum(AdlerVector128::addWeightedSum(_mm_setzero_si128(), data, weights));
    const UInt32 s1 = adler & 0xFFFF;
    const UInt32 s2 = (adler >> 16) + s1 * static_cast<UInt32>(size) + weighted_sum;
    return ((s2 % ADLER32_BASE) << 16) | ((s1 + sum) % ADLER32_BASE);
}

#endif

#pragma clang attribute push(__attribute__((target("avx2"))), apply_to = function)

struct AdlerVector256
{
    using Type = __m256i;
    static constexpr size_t SIZE = 32;
    static constexpr int LOG2_SIZE = 5;

    ALWAYS_INLINE static Type load(const void * p) { return _mm256_loadu_si256(static_cast<const __m256i *>(p)); }
    ALWAYS_INLINE static Type zero() { return _mm256_setzero_si256(); }
    ALWAYS_INLINE static Type add(Type a, Type b) { return _mm256_add_epi32(a, b); }
    ALWAYS_INLINE static Type bitAnd(Type a, Type b) { return _mm256_and_si256(a, b); }
    ALWAYS_INLINE static Type shiftLeft(Type v, int bits) { return _mm256_slli_epi32(v, bits); }
    ALWAYS_INLINE static Type multiply(Type v, UInt32 n) { return _mm256_mullo_epi32(v, _mm256_set1_epi32(static_cast<int>(n))); }

    ALWAYS_INLINE static Type addSum(Type sums, Type data)
    {
        return _mm256_add_epi32(sums, _mm256_sad_epu8(data, _mm256_setzero_si256()));
    }

    ALWAYS_INLINE static Type addWeightedSum(Type sums, Type data, Type weights)
    {
        return _mm256_add_epi32(sums, _mm256_madd_epi16(_mm256_maddubs_epi16(data, weights), _mm256_set1_epi16(1)));
    }

    ALWAYS_INLINE static UInt32 sum(Type v)
    {
        __m128i half = _mm_add_epi32(_mm256_castsi256_si128(v), _mm256_extracti128_si256(v, 1));
        half = _mm_add_epi32(half, _mm_shuffle_epi32(half, 0x4E));
        half = _mm_add_epi32(half, _mm_shuffle_epi32(half, 0xB1));
        return static_cast<UInt32>(_mm_cvtsi128_si32(half));
    }
};

#pragma clang attribute pop

#pragma clang attribute push(__attribute__((target("avx2,avxvnni"))), apply_to = function)

struct AdlerVector256Vnni : AdlerVector256
{
    ALWAYS_INLINE static Type addSum(Type sums, Type data) { return _mm256_dpbusd_avx_epi32(sums, data, _mm256_set1_epi8(1)); }
    ALWAYS_INLINE static Type addWeightedSum(Type sums, Type data, Type weights) { return _mm256_dpbusd_avx_epi32(sums, data, weights); }
};

#pragma clang attribute pop

#pragma clang attribute push(__attribute__((target("avx512bw"))), apply_to = function)

struct AdlerVector512
{
    using Type = __m512i;
    static constexpr size_t SIZE = 64;
    static constexpr int LOG2_SIZE = 6;

    ALWAYS_INLINE static Type load(const void * p) { return _mm512_loadu_si512(p); }
    ALWAYS_INLINE static Type zero() { return _mm512_setzero_si512(); }
    ALWAYS_INLINE static Type add(Type a, Type b) { return _mm512_add_epi32(a, b); }
    ALWAYS_INLINE static Type bitAnd(Type a, Type b) { return _mm512_and_si512(a, b); }
    ALWAYS_INLINE static Type shiftLeft(Type v, int bits) { return _mm512_slli_epi32(v, static_cast<unsigned>(bits)); }
    ALWAYS_INLINE static Type multiply(Type v, UInt32 n) { return _mm512_mullo_epi32(v, _mm512_set1_epi32(static_cast<int>(n))); }

    ALWAYS_INLINE static Type addSum(Type sums, Type data)
    {
        return _mm512_add_epi32(sums, _mm512_sad_epu8(data, _mm512_setzero_si512()));
    }

    ALWAYS_INLINE static Type addWeightedSum(Type sums, Type data, Type weights)
    {
        return _mm512_add_epi32(sums, _mm512_madd_epi16(_mm512_maddubs_epi16(data, weights), _mm512_set1_epi16(1)));
    }

    ALWAYS_INLINE static UInt32 sum(Type v)
    {
        const __m256i quarter = _mm256_add_epi32(_mm512_castsi512_si256(v), _mm512_extracti64x4_epi64(v, 1));
        __m128i half = _mm_add_epi32(_mm256_castsi256_si128(quarter), _mm256_extracti128_si256(quarter, 1));
        half = _mm_add_epi32(half, _mm_shuffle_epi32(half, 0x4E));
        half = _mm_add_epi32(half, _mm_shuffle_epi32(half, 0xB1));
        return static_cast<UInt32>(_mm_cvtsi128_si32(half));
    }
};

#pragma clang attribute pop

#pragma clang attribute push(__attribute__((target("avx512bw,avx512vnni"))), apply_to = function)

struct AdlerVector512Vnni : AdlerVector512
{
    ALWAYS_INLINE static Type addSum(Type sums, Type data) { return _mm512_dpbusd_epi32(sums, data, _mm512_set1_epi8(1)); }
    ALWAYS_INLINE static Type addWeightedSum(Type sums, Type data, Type weights) { return _mm512_dpbusd_epi32(sums, data, weights); }
};

#pragma clang attribute pop

/// The algorithm is written once and is compiled for every kind of vectors: see the comment in the CRC-32 part.
#define DEFLATE_ADLER32_TIER(NAME, VECTOR, PUSH_TARGET, ...) \
    namespace NAME \
    { \
    _Pragma(PUSH_TARGET) \
    using V = VECTOR; \
    __VA_ARGS__ \
    _Pragma("clang attribute pop") \
    }

#define DEFLATE_ADLER32(...) \
    DEFLATE_ADLER32_128(__VA_ARGS__) \
    DEFLATE_ADLER32_TIER(AdlerTier256, AdlerVector256, \
        "clang attribute push(__attribute__((target(\"avx2\"))), apply_to = function)", __VA_ARGS__) \
    DEFLATE_ADLER32_TIER(AdlerTier256Vnni, AdlerVector256Vnni, \
        "clang attribute push(__attribute__((target(\"avx2,avxvnni\"))), apply_to = function)", __VA_ARGS__) \
    DEFLATE_ADLER32_TIER(AdlerTier512, AdlerVector512, \
        "clang attribute push(__attribute__((target(\"avx512bw\"))), apply_to = function)", __VA_ARGS__) \
    DEFLATE_ADLER32_TIER(AdlerTier512Vnni, AdlerVector512Vnni, \
        "clang attribute push(__attribute__((target(\"avx512bw,avx512vnni\"))), apply_to = function)", __VA_ARGS__)

#if defined(__SSSE3__) && defined(__SSE4_1__)
#    define DEFLATE_ADLER32_128(...) \
        namespace AdlerTier128 \
        { \
        using V = AdlerVector128; \
        __VA_ARGS__ \
        }
#else
#    define DEFLATE_ADLER32_128(...)
#endif

DEFLATE_ADLER32(

/// The size is not less than the size of a vector.
UInt32 adler32Vectors(UInt32 adler, const UInt8 * p, size_t size)
{
    constexpr size_t N = V::SIZE;

    /// Loads of long inputs are aligned: a load of a whole cache line that is not aligned always touches two lines.
    if (size >= 65536 && reinterpret_cast<uintptr_t>(p) % N)
    {
        const size_t head = N - reinterpret_cast<uintptr_t>(p) % N;
        adler = adler32Bytes(adler, p, head);
        p += head;
        size -= head;
    }

    UInt32 s1 = adler & 0xFFFF;
    UInt32 s2 = adler >> 16;
    const UInt8 * end = p + size;
    const V::Type weights = V::load(&ADLER32_WEIGHTS[64 - N]);

    /// The vectors between two modulo operations, so that the sums do not overflow together with the last bytes
    /// that are not a whole vector.
    constexpr size_t max_vectors = (ADLER32_MAX_CHUNK - (N - 1)) / N;

    while (true)
    {
        size_t vectors = std::min(size / N, max_vectors);
        size -= N * vectors;
        const bool last = size < N;
        s2 += s1 * static_cast<UInt32>(N * vectors + (last ? size : 0));

        /// The sums over the data of this round: of the bytes, and of the bytes with the weights that count
        /// from the current position.
        V::Type sums1 = V::zero();
        V::Type sums2 = V::zero();

        if (vectors >= 4)
        {
            V::Type sums1b = V::zero();
            V::Type sums1c = V::zero();
            V::Type sums1d = V::zero();
            V::Type sums2b = V::zero();
            V::Type sums2c = V::zero();
            V::Type sums2d = V::zero();
            V::Type previous = V::zero();
            V::Type previous_b = V::zero();
            V::Type previous_c = V::zero();
            V::Type previous_d = V::zero();
            do
            {
                const V::Type data_a = V::load(p);
                const V::Type data_b = V::load(p + N);
                const V::Type data_c = V::load(p + 2 * N);
                const V::Type data_d = V::load(p + 3 * N);
                previous = V::add(previous, sums1);
                previous_b = V::add(previous_b, sums1b);
                previous_c = V::add(previous_c, sums1c);
                previous_d = V::add(previous_d, sums1d);
                sums1 = V::addSum(sums1, data_a);
                sums1b = V::addSum(sums1b, data_b);
                sums1c = V::addSum(sums1c, data_c);
                sums1d = V::addSum(sums1d, data_d);
                sums2 = V::addWeightedSum(sums2, data_a, weights);
                sums2b = V::addWeightedSum(sums2b, data_b, weights);
                sums2c = V::addWeightedSum(sums2c, data_c, weights);
                sums2d = V::addWeightedSum(sums2d, data_d, weights);
                p += 4 * N;
                vectors -= 4;
            } while (vectors >= 4);

            /// The first vector of every four is three vectors before their end, the second is two, the third is one:
            /// N * (3 * a + 2 * b + c). And everything is 4 * N away from what follows it.
            const V::Type ab = V::add(sums1, sums1b);
            const V::Type abc = V::add(ab, sums1c);
            const V::Type positions = V::add(V::add(abc, ab), sums1);
            previous = V::add(V::add(previous, previous_b), V::add(previous_c, previous_d));
            sums2 = V::add(V::add(sums2, sums2b), V::add(sums2c, sums2d));
            sums2 = V::add(sums2, V::add(V::shiftLeft(previous, V::LOG2_SIZE + 2), V::shiftLeft(positions, V::LOG2_SIZE)));
            sums1 = V::add(abc, sums1d);
        }

        for (; vectors; --vectors, p += N)
        {
            const V::Type data = V::load(p);
            sums2 = V::add(sums2, V::shiftLeft(sums1, V::LOG2_SIZE));
            sums1 = V::addSum(sums1, data);
            sums2 = V::addWeightedSum(sums2, data, weights);
        }

        if (last && size)
        {
            /// The last bytes that are not a whole vector: the last vector of the data without the bytes that are
            /// counted already. What is counted is now `size` bytes further from the end.
            const V::Type data = V::bitAnd(V::load(end - N), V::load(&ADLER32_MASKS[64 - N + size]));
            sums2 = V::add(sums2, V::multiply(sums1, static_cast<UInt32>(size)));
            sums1 = V::addSum(sums1, data);
            sums2 = V::addWeightedSum(sums2, data, weights);
        }

        s1 = (s1 + V::sum(sums1)) % ADLER32_BASE;
        s2 = (s2 + V::sum(sums2)) % ADLER32_BASE;
        if (last)
            return (s2 << 16) | s1;
    }
}

)

ALWAYS_INLINE UInt32 adler32Impl(UInt32 adler, const UInt8 * p, size_t size)
{
    if (size < 16)
    {
#if defined(__SSSE3__) && defined(__SSE4_1__)
        if (size >= 8)
            return adler32Tiny(adler, p, size);
#endif
        return adler32FewBytes(adler, p, size);
    }

    const CPUFeatures & features = CPUFeatures::instance();
    if (size >= 64 && features.avx512)
        return features.avx512vnni ? AdlerTier512Vnni::adler32Vectors(adler, p, size) : AdlerTier512::adler32Vectors(adler, p, size);
    if (size >= 32 && features.avx2)
        return features.avxvnni ? AdlerTier256Vnni::adler32Vectors(adler, p, size) : AdlerTier256::adler32Vectors(adler, p, size);
#if defined(__SSSE3__) && defined(__SSE4_1__)
    return AdlerTier128::adler32Vectors(adler, p, size);
#else
    return adler32Portable(adler, p, size);
#endif
}

#else

ALWAYS_INLINE UInt32 adler32Impl(UInt32 adler, const UInt8 * p, size_t size)
{
    return adler32Portable(adler, p, size);
}

#endif

}


UInt32 crc32(UInt32 crc, const void * data, size_t size)
{
    return crc32Impl<CRC32IEEE>(crc, static_cast<const UInt8 *>(data), size);
}

UInt32 crc32c(UInt32 crc, const void * data, size_t size)
{
    return crc32Impl<CRC32C>(crc, static_cast<const UInt8 *>(data), size);
}

UInt32 adler32(UInt32 adler, const void * data, size_t size)
{
    return adler32Impl(adler, static_cast<const UInt8 *>(data), size);
}

UInt32 crc32Combine(UInt32 crc1, UInt32 crc2, UInt64 len2)
{
    /// x^(2^i) mod P. The powers repeat with the period of 32, because x^(2^32) = x.
    static constexpr auto powers = []
    {
        std::array<UInt32, 32> res{};
        res[0] = 0x40000000;
        for (size_t i = 1; i < 32; ++i)
            res[i] = multiplyModP<CRC32IEEE>(res[i - 1], res[i - 1]);
        return res;
    }();

    /// The first checksum is multiplied by x^(8 * len2): the negations of the registers cancel out.
    UInt32 multiplier = 0x80000000;
    for (size_t i = 3; len2; len2 >>= 1, ++i)
        if (len2 & 1)
            multiplier = multiplyModP<CRC32IEEE>(multiplier, powers[i % 32]);
    return multiplyModP<CRC32IEEE>(crc1, multiplier) ^ crc2;
}

UInt32 adler32Combine(UInt32 adler1, UInt32 adler2, UInt64 len2)
{
    /// s1 = s1' + s1'' - 1, and s2 = s2' + s2'' + len2 * (s1' - 1), all modulo 65521.
    const UInt32 remainder = static_cast<UInt32>(len2 % ADLER32_BASE);
    UInt32 s1 = adler1 & 0xFFFF;
    UInt32 s2 = (remainder * s1) % ADLER32_BASE;
    s1 += (adler2 & 0xFFFF) + ADLER32_BASE - 1;
    s2 += (adler1 >> 16) + (adler2 >> 16) + ADLER32_BASE - remainder;
    if (s1 >= ADLER32_BASE)
        s1 -= ADLER32_BASE;
    if (s1 >= ADLER32_BASE)
        s1 -= ADLER32_BASE;
    if (s2 >= (ADLER32_BASE << 1))
        s2 -= (ADLER32_BASE << 1);
    if (s2 >= ADLER32_BASE)
        s2 -= ADLER32_BASE;
    return s1 | (s2 << 16);
}


namespace Testing
{

namespace
{

/// The kernels to the interface of `crc32`: all of them take the register, and some return it.
template <UInt32 (*KERNEL)(UInt32, const UInt8 *, size_t)>
UInt32 withRegister(UInt32 crc, const void * data, size_t size)
{
    return ~KERNEL(~crc, static_cast<const UInt8 *>(data), size);
}

template <UInt32 (*KERNEL)(UInt32, const UInt8 *, size_t)>
[[maybe_unused]] UInt32 toChecksum(UInt32 crc, const void * data, size_t size)
{
    return KERNEL(~crc, static_cast<const UInt8 *>(data), size);
}

template <typename C>
void addKernels(std::vector<CRCKernel> & kernels) /// STYLE_CHECK_ALLOW_STD_CONTAINERS
{
    constexpr bool castagnoli = std::is_same_v<C, CRC32C>;
    constexpr size_t any = std::numeric_limits<size_t>::max();
    kernels.push_back({"tables", castagnoli, 0, any, withRegister<crc32Portable<C>>});

#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
    kernels.push_back({"CRC32 instructions", castagnoli, 0, any, withRegister<crc32Serial<C>>});
#endif

#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32) && defined(__ARM_FEATURE_AES) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__
    kernels.push_back({"short", castagnoli, MIN_SIZE_FOR_VECTORS, MIN_SIZE_FOR_DIRECT - 1, toChecksum<crc32Short<C>>});
    kernels.push_back({"direct", castagnoli, MIN_SIZE_FOR_DIRECT, MAX_SIZE_FOR_DIRECT, toChecksum<crc32Direct<C>>});
    kernels.push_back({"long", castagnoli, MIN_SIZE_FOR_BLOCKS, any, [](UInt32 crc, const void * data, size_t size)
        { return crc32Long<C>(~crc, static_cast<const UInt8 *>(data), size, false); }});
    if (has_eor3)
    {
        kernels.push_back({"direct with EOR3", castagnoli, MIN_SIZE_FOR_DIRECT, MAX_SIZE_FOR_DIRECT_WITH_EOR3,
            toChecksum<crc32DirectWithEOR3<C>>});
        kernels.push_back({"long with EOR3", castagnoli, MIN_SIZE_FOR_BLOCKS, any, [](UInt32 crc, const void * data, size_t size)
            { return crc32Long<C>(~crc, static_cast<const UInt8 *>(data), size, true); }});
    }
#elif defined(__x86_64__)
#    if defined(__SSE4_2__)
    if constexpr (castagnoli)
        kernels.push_back({"SSE 4.2", castagnoli, 0, any, withRegister<crc32cSerial>});
#    endif
#    if defined(__PCLMUL__) && defined(__SSE4_1__)
    kernels.push_back({"folding 128", castagnoli, 16, any, withRegister<CRC32Tier128::crc32Folding<C>>});
#    endif
    if (has_folding_256)
        kernels.push_back({"folding 256", castagnoli, 16, any, withRegister<CRC32Tier256::crc32Folding<C>>});
    if (has_folding_512)
        kernels.push_back({"folding 512", castagnoli, 16, any, withRegister<CRC32Tier512::crc32Folding<C>>});
#endif
}

}

std::vector<CRCKernel> crcKernels() /// STYLE_CHECK_ALLOW_STD_CONTAINERS
{
    std::vector<CRCKernel> kernels; /// STYLE_CHECK_ALLOW_STD_CONTAINERS
    addKernels<CRC32IEEE>(kernels);
    addKernels<CRC32C>(kernels);
    return kernels;
}

}

}
