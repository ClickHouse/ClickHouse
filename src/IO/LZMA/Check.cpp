#include <IO/LZMA/Check.h>

#include <base/defines.h>
#include <base/unaligned.h>

#include <array>
#include <bit>
#include <cstring>

#if defined(__x86_64__) && defined(__PCLMUL__) && defined(__SSE4_1__)
#    define LZMA_CRC_X86_CLMUL 1
#    include <immintrin.h>
#elif defined(__aarch64__) && defined(__ARM_FEATURE_AES) && defined(__ARM_FEATURE_CRC32)
#    define LZMA_CRC_ARM_PMULL 1
#    include <arm_acle.h>
#    include <arm_neon.h>
#endif

#if defined(__aarch64__) && defined(__ARM_FEATURE_SHA2)
#    define LZMA_SHA256_ARM 1
#    include <arm_neon.h>
#elif defined(__x86_64__)
#    define LZMA_SHA256_X86 1
#    include <cpuid.h>
#    include <immintrin.h>
#endif


namespace DB::LZMA
{

namespace
{

constexpr UInt32 CRC32_POLYNOMIAL = 0xEDB88320U;
constexpr UInt64 CRC64_POLYNOMIAL = 0xC96C5795D7870F42ULL;

/// The tables for the "slicing by 8" method: the first one is the plain table for one byte.
template <typename T>
constexpr std::array<std::array<T, 256>, 8> makeCRCTables(T polynomial)
{
    std::array<std::array<T, 256>, 8> tables{};
    for (size_t i = 0; i < 256; ++i)
    {
        T value = static_cast<T>(i);
        for (size_t bit = 0; bit < 8; ++bit)
            value = (value & 1) ? (value >> 1) ^ polynomial : value >> 1;
        tables[0][i] = value;
    }
    for (size_t slice = 1; slice < 8; ++slice)
        for (size_t i = 0; i < 256; ++i)
            tables[slice][i] = (tables[slice - 1][i] >> 8) ^ tables[0][tables[slice - 1][i] & 0xFF];
    return tables;
}

constexpr auto crc32_tables = makeCRCTables<UInt32>(CRC32_POLYNOMIAL);
constexpr auto crc64_tables = makeCRCTables<UInt64>(CRC64_POLYNOMIAL);

/// Processes bytes one by one. `crc` is the internal (inverted) state.
template <typename T, typename Tables>
ALWAYS_INLINE inline T crcBytes(const Tables & tables, const UInt8 * data, size_t size, T crc)
{
    for (size_t i = 0; i < size; ++i)
        crc = tables[0][(crc ^ data[i]) & 0xFF] ^ (crc >> 8);
    return crc;
}

[[maybe_unused]] UInt32 crc32Generic(const UInt8 * data, size_t size, UInt32 crc)
{
    while (size >= 8)
    {
        UInt64 value = unalignedLoadLittleEndian<UInt64>(data) ^ crc;
        crc = crc32_tables[7][value & 0xFF] ^ crc32_tables[6][(value >> 8) & 0xFF] ^ crc32_tables[5][(value >> 16) & 0xFF]
            ^ crc32_tables[4][(value >> 24) & 0xFF] ^ crc32_tables[3][(value >> 32) & 0xFF] ^ crc32_tables[2][(value >> 40) & 0xFF]
            ^ crc32_tables[1][(value >> 48) & 0xFF] ^ crc32_tables[0][value >> 56];
        data += 8;
        size -= 8;
    }
    return crcBytes(crc32_tables, data, size, crc);
}

[[maybe_unused]] UInt64 crc64Generic(const UInt8 * data, size_t size, UInt64 crc)
{
    while (size >= 8)
    {
        UInt64 value = unalignedLoadLittleEndian<UInt64>(data) ^ crc;
        crc = crc64_tables[7][value & 0xFF] ^ crc64_tables[6][(value >> 8) & 0xFF] ^ crc64_tables[5][(value >> 16) & 0xFF]
            ^ crc64_tables[4][(value >> 24) & 0xFF] ^ crc64_tables[3][(value >> 32) & 0xFF] ^ crc64_tables[2][(value >> 40) & 0xFF]
            ^ crc64_tables[1][(value >> 48) & 0xFF] ^ crc64_tables[0][value >> 56];
        data += 8;
        size -= 8;
    }
    return crcBytes(crc64_tables, data, size, crc);
}

#if defined(LZMA_CRC_X86_CLMUL) || defined(LZMA_CRC_ARM_PMULL)

/** The calculation with carry-less multiplication, as in "Fast CRC Computation for Generic Polynomials
  * Using PCLMULQDQ Instruction" by Gopal et al.: the data is treated as a polynomial, and 128 bits of it
  * can be "folded" onto the following data by multiplying the two halves by precomputed constants.
  * Four accumulators process 64 bytes per iteration. The constants are the same as in XZ Utils.
  */
#if defined(LZMA_CRC_X86_CLMUL)

using Vector = __m128i;

ALWAYS_INLINE inline Vector load(const UInt8 * data) { return _mm_loadu_si128(reinterpret_cast<const __m128i *>(data)); }
ALWAYS_INLINE inline Vector makeVector(UInt64 high, UInt64 low) { return _mm_set_epi64x(static_cast<Int64>(high), static_cast<Int64>(low)); }
ALWAYS_INLINE inline Vector exclusiveOr(Vector a, Vector b) { return _mm_xor_si128(a, b); }
ALWAYS_INLINE inline Vector multiplyLowLow(Vector a, Vector b) { return _mm_clmulepi64_si128(a, b, 0x00); }
ALWAYS_INLINE inline Vector multiplyHighHigh(Vector a, Vector b) { return _mm_clmulepi64_si128(a, b, 0x11); }
ALWAYS_INLINE inline Vector multiplyLowHigh(Vector a, Vector b) { return _mm_clmulepi64_si128(a, b, 0x10); }
ALWAYS_INLINE inline Vector highToLow(Vector a) { return _mm_srli_si128(a, 8); }
ALWAYS_INLINE inline Vector lowToHigh(Vector a) { return _mm_slli_si128(a, 8); }
ALWAYS_INLINE inline UInt64 getHigh(Vector a) { return static_cast<UInt64>(_mm_extract_epi64(a, 1)); }

#else

using Vector = uint64x2_t;

ALWAYS_INLINE inline Vector load(const UInt8 * data) { return vreinterpretq_u64_u8(vld1q_u8(reinterpret_cast<const uint8_t *>(data))); }
ALWAYS_INLINE inline Vector makeVector(UInt64 high, UInt64 low) { return vcombine_u64(vcreate_u64(low), vcreate_u64(high)); }
ALWAYS_INLINE inline Vector exclusiveOr(Vector a, Vector b) { return veorq_u64(a, b); }
ALWAYS_INLINE inline Vector multiplyLowLow(Vector a, Vector b)
{
    return vreinterpretq_u64_p128(vmull_p64(vgetq_lane_u64(a, 0), vgetq_lane_u64(b, 0)));
}
ALWAYS_INLINE inline Vector multiplyHighHigh(Vector a, Vector b)
{
    return vreinterpretq_u64_p128(vmull_high_p64(vreinterpretq_p64_u64(a), vreinterpretq_p64_u64(b)));
}
ALWAYS_INLINE inline Vector multiplyLowHigh(Vector a, Vector b)
{
    return vreinterpretq_u64_p128(vmull_p64(vgetq_lane_u64(a, 0), vgetq_lane_u64(b, 1)));
}
ALWAYS_INLINE inline Vector highToLow(Vector a) { return vextq_u64(a, vdupq_n_u64(0), 1); }
ALWAYS_INLINE inline Vector lowToHigh(Vector a) { return vextq_u64(vdupq_n_u64(0), a, 1); }
ALWAYS_INLINE inline UInt64 getHigh(Vector a) { return vgetq_lane_u64(a, 1); }

#endif

ALWAYS_INLINE inline Vector fold(Vector value, Vector constants)
{
    return exclusiveOr(multiplyLowLow(value, constants), multiplyHighHigh(value, constants));
}

/** Folds all the full 16-byte blocks of the data (there has to be at least one) into 128 bits,
  * which are then reduced to 64 bits. The caller finishes the reduction, as it depends on the size of the CRC.
  * `crc` is the internal (inverted) state.
  */
ALWAYS_INLINE inline Vector foldBlocks(const UInt8 * data, size_t blocks, UInt64 crc, Vector fold512, Vector fold128)
{
    Vector v0 = exclusiveOr(makeVector(0, crc), load(data));
    data += 16;
    --blocks;

    if (blocks >= 3)
    {
        Vector v1 = load(data);
        Vector v2 = load(data + 16);
        Vector v3 = load(data + 32);
        data += 48;
        blocks -= 3;

        while (blocks >= 4)
        {
            v0 = exclusiveOr(load(data), fold(v0, fold512));
            v1 = exclusiveOr(load(data + 16), fold(v1, fold512));
            v2 = exclusiveOr(load(data + 32), fold(v2, fold512));
            v3 = exclusiveOr(load(data + 48), fold(v3, fold512));
            data += 64;
            blocks -= 4;
        }

        v0 = exclusiveOr(v1, fold(v0, fold128));
        v0 = exclusiveOr(v2, fold(v0, fold128));
        v0 = exclusiveOr(v3, fold(v0, fold128));
    }

    while (blocks)
    {
        v0 = exclusiveOr(load(data), fold(v0, fold128));
        data += 16;
        --blocks;
    }

    /// From 128 to 64 bits.
    Vector high = highToLow(v0);
    return exclusiveOr(multiplyLowHigh(v0, fold128), high);
}

UInt64 crc64Folding(const UInt8 * data, size_t size, UInt64 crc)
{
    const Vector fold512 = makeVector(0x081f6054a7842df4ULL, 0x6ae3efbb9dd441f3ULL);
    const Vector fold128 = makeVector(0xdabe95afc7875f40ULL, 0xe05dd497ca393ae4ULL);
    const Vector mu_p = makeVector(0x9c3e466c172963d5ULL, 0x92d8af2baf0e1e84ULL);

    size_t blocks = size / 16;
    Vector v0 = foldBlocks(data, blocks, crc, fold512, fold128);

    /// The Barrett reduction.
    Vector v1 = multiplyLowHigh(v0, mu_p);
    Vector v2 = lowToHigh(v1);
    v1 = multiplyLowLow(v1, mu_p);
    v0 = exclusiveOr(exclusiveOr(v0, v2), v1);
    crc = getHigh(v0);

    return crcBytes(crc64_tables, data + blocks * 16, size % 16, crc);
}

#endif

#if defined(LZMA_CRC_X86_CLMUL)

UInt32 crc32Folding(const UInt8 * data, size_t size, UInt32 crc)
{
    const Vector fold512 = makeVector(0x1d9513d7ULL, 0x8f352d95ULL);
    const Vector fold128 = makeVector(0xccaa009eULL, 0xae689191ULL);
    const Vector mu_p = makeVector(0xb4e5b025f7011641ULL, 0x1db710640ULL);

    size_t blocks = size / 16;
    Vector v0 = foldBlocks(data, blocks, crc, fold512, fold128);

    Vector v1 = multiplyLowHigh(v0, mu_p);
    v1 = multiplyLowLow(v1, mu_p);
    v0 = exclusiveOr(v0, v1);
    crc = static_cast<UInt32>(_mm_extract_epi32(v0, 2));

    return crcBytes(crc32_tables, data + blocks * 16, size % 16, crc);
}

#endif

}


UInt32 crc32(const UInt8 * data, size_t size, UInt32 crc)
{
    crc = ~crc;
#if defined(LZMA_CRC_ARM_PMULL)
    /// The instructions of the CPU calculate exactly this CRC.
    while (size >= 8)
    {
        crc = __crc32d(crc, unalignedLoadLittleEndian<UInt64>(data));
        data += 8;
        size -= 8;
    }
    while (size)
    {
        crc = __crc32b(crc, *data);
        ++data;
        --size;
    }
#elif defined(LZMA_CRC_X86_CLMUL)
    if (size >= 16)
        crc = crc32Folding(data, size, crc);
    else
        crc = crcBytes(crc32_tables, data, size, crc);
#else
    crc = crc32Generic(data, size, crc);
#endif
    return ~crc;
}

UInt64 crc64(const UInt8 * data, size_t size, UInt64 crc)
{
    crc = ~crc;
#if defined(LZMA_CRC_X86_CLMUL) || defined(LZMA_CRC_ARM_PMULL)
    if (size >= 16)
        crc = crc64Folding(data, size, crc);
    else
        crc = crcBytes(crc64_tables, data, size, crc);
#else
    crc = crc64Generic(data, size, crc);
#endif
    return ~crc;
}


namespace
{

constexpr UInt32 SHA256_K[64] = {
    0x428A2F98, 0x71374491, 0xB5C0FBCF, 0xE9B5DBA5, 0x3956C25B, 0x59F111F1, 0x923F82A4, 0xAB1C5ED5,
    0xD807AA98, 0x12835B01, 0x243185BE, 0x550C7DC3, 0x72BE5D74, 0x80DEB1FE, 0x9BDC06A7, 0xC19BF174,
    0xE49B69C1, 0xEFBE4786, 0x0FC19DC6, 0x240CA1CC, 0x2DE92C6F, 0x4A7484AA, 0x5CB0A9DC, 0x76F988DA,
    0x983E5152, 0xA831C66D, 0xB00327C8, 0xBF597FC7, 0xC6E00BF3, 0xD5A79147, 0x06CA6351, 0x14292967,
    0x27B70A85, 0x2E1B2138, 0x4D2C6DFC, 0x53380D13, 0x650A7354, 0x766A0ABB, 0x81C2C92E, 0x92722C85,
    0xA2BFE8A1, 0xA81A664B, 0xC24B8B70, 0xC76C51A3, 0xD192E819, 0xD6990624, 0xF40E3585, 0x106AA070,
    0x19A4C116, 0x1E376C08, 0x2748774C, 0x34B0BCB5, 0x391C0CB3, 0x4ED8AA4A, 0x5B9CCA4F, 0x682E6FF3,
    0x748F82EE, 0x78A5636F, 0x84C87814, 0x8CC70208, 0x90BEFFFA, 0xA4506CEB, 0xBEF9A3F7, 0xC67178F2,
};

[[maybe_unused]] void sha256BlocksGeneric(UInt32 * state, const UInt8 * data, size_t blocks)
{
    while (blocks)
    {
        UInt32 w[64];
        for (size_t i = 0; i < 16; ++i)
            w[i] = unalignedLoadBigEndian<UInt32>(data + 4 * i);
        for (size_t i = 16; i < 64; ++i)
        {
            UInt32 s0 = std::rotr(w[i - 15], 7) ^ std::rotr(w[i - 15], 18) ^ (w[i - 15] >> 3);
            UInt32 s1 = std::rotr(w[i - 2], 17) ^ std::rotr(w[i - 2], 19) ^ (w[i - 2] >> 10);
            w[i] = w[i - 16] + s0 + w[i - 7] + s1;
        }

        UInt32 a = state[0];
        UInt32 b = state[1];
        UInt32 c = state[2];
        UInt32 d = state[3];
        UInt32 e = state[4];
        UInt32 f = state[5];
        UInt32 g = state[6];
        UInt32 h = state[7];

        for (size_t i = 0; i < 64; ++i)
        {
            UInt32 s1 = std::rotr(e, 6) ^ std::rotr(e, 11) ^ std::rotr(e, 25);
            UInt32 ch = (e & f) ^ (~e & g);
            UInt32 t1 = h + s1 + ch + SHA256_K[i] + w[i];
            UInt32 s0 = std::rotr(a, 2) ^ std::rotr(a, 13) ^ std::rotr(a, 22);
            UInt32 maj = (a & b) ^ (a & c) ^ (b & c);
            UInt32 t2 = s0 + maj;
            h = g;
            g = f;
            f = e;
            e = d + t1;
            d = c;
            c = b;
            b = a;
            a = t1 + t2;
        }

        state[0] += a;
        state[1] += b;
        state[2] += c;
        state[3] += d;
        state[4] += e;
        state[5] += f;
        state[6] += g;
        state[7] += h;

        data += 64;
        --blocks;
    }
}

#if defined(LZMA_SHA256_ARM)

void sha256Blocks(UInt32 * state, const UInt8 * data, size_t blocks)
{
    uint32x4_t state0 = vld1q_u32(state);
    uint32x4_t state1 = vld1q_u32(state + 4);

    while (blocks)
    {
        const uint32x4_t saved0 = state0;
        const uint32x4_t saved1 = state1;

        const uint8_t * bytes = reinterpret_cast<const uint8_t *>(data);
        uint32x4_t m0 = vreinterpretq_u32_u8(vrev32q_u8(vld1q_u8(bytes)));
        uint32x4_t m1 = vreinterpretq_u32_u8(vrev32q_u8(vld1q_u8(bytes + 16)));
        uint32x4_t m2 = vreinterpretq_u32_u8(vrev32q_u8(vld1q_u8(bytes + 32)));
        uint32x4_t m3 = vreinterpretq_u32_u8(vrev32q_u8(vld1q_u8(bytes + 48)));

        for (size_t i = 0; i < 64; i += 16)
        {
            uint32x4_t wk = vaddq_u32(m0, vld1q_u32(SHA256_K + i));
            uint32x4_t tmp = state0;
            state0 = vsha256hq_u32(state0, state1, wk);
            state1 = vsha256h2q_u32(state1, tmp, wk);
            if (i < 48)
                m0 = vsha256su1q_u32(vsha256su0q_u32(m0, m1), m2, m3);

            wk = vaddq_u32(m1, vld1q_u32(SHA256_K + i + 4));
            tmp = state0;
            state0 = vsha256hq_u32(state0, state1, wk);
            state1 = vsha256h2q_u32(state1, tmp, wk);
            if (i < 48)
                m1 = vsha256su1q_u32(vsha256su0q_u32(m1, m2), m3, m0);

            wk = vaddq_u32(m2, vld1q_u32(SHA256_K + i + 8));
            tmp = state0;
            state0 = vsha256hq_u32(state0, state1, wk);
            state1 = vsha256h2q_u32(state1, tmp, wk);
            if (i < 48)
                m2 = vsha256su1q_u32(vsha256su0q_u32(m2, m3), m0, m1);

            wk = vaddq_u32(m3, vld1q_u32(SHA256_K + i + 12));
            tmp = state0;
            state0 = vsha256hq_u32(state0, state1, wk);
            state1 = vsha256h2q_u32(state1, tmp, wk);
            if (i < 48)
                m3 = vsha256su1q_u32(vsha256su0q_u32(m3, m0), m1, m2);
        }

        state0 = vaddq_u32(state0, saved0);
        state1 = vaddq_u32(state1, saved1);

        data += 64;
        --blocks;
    }

    vst1q_u32(state, state0);
    vst1q_u32(state + 4, state1);
}

#elif defined(LZMA_SHA256_X86)

/// The SHA extensions are not in the baseline of the supported CPUs, so they are checked at runtime.
__attribute__((__target__("sha,sse4.1,ssse3")))
void sha256BlocksSHANI(UInt32 * state, const UInt8 * data, size_t blocks)
{
    const __m128i shuffle_mask = _mm_set_epi64x(0x0c0d0e0f08090a0bULL, 0x0405060700010203ULL);

    __m128i tmp = _mm_loadu_si128(reinterpret_cast<const __m128i *>(state));
    __m128i state1 = _mm_loadu_si128(reinterpret_cast<const __m128i *>(state + 4));
    tmp = _mm_shuffle_epi32(tmp, 0xB1);                 /// CDAB
    state1 = _mm_shuffle_epi32(state1, 0x1B);           /// EFGH
    __m128i state0 = _mm_alignr_epi8(tmp, state1, 8);   /// ABEF
    state1 = _mm_blend_epi16(state1, tmp, 0xF0);        /// CDGH

    while (blocks)
    {
        const __m128i saved0 = state0;
        const __m128i saved1 = state1;

        __m128i m[4];
        for (size_t i = 0; i < 4; ++i)
            m[i] = _mm_shuffle_epi8(_mm_loadu_si128(reinterpret_cast<const __m128i *>(data + 16 * i)), shuffle_mask);

        for (size_t i = 0; i < 16; ++i)
        {
            __m128i & current = m[i % 4];
            __m128i wk = _mm_add_epi32(current, _mm_loadu_si128(reinterpret_cast<const __m128i *>(SHA256_K + 4 * i)));
            state1 = _mm_sha256rnds2_epu32(state1, state0, wk);
            wk = _mm_shuffle_epi32(wk, 0x0E);
            state0 = _mm_sha256rnds2_epu32(state0, state1, wk);

            if (i < 12)
            {
                /// The message schedule for the round `i + 4`.
                __m128i & m1 = m[(i + 1) % 4];
                __m128i & m2 = m[(i + 2) % 4];
                __m128i & m3 = m[(i + 3) % 4];
                __m128i next = _mm_sha256msg1_epu32(current, m1);
                next = _mm_add_epi32(next, _mm_alignr_epi8(m3, m2, 4));
                current = _mm_sha256msg2_epu32(next, m3);
            }
        }

        state0 = _mm_add_epi32(state0, saved0);
        state1 = _mm_add_epi32(state1, saved1);

        data += 64;
        --blocks;
    }

    tmp = _mm_shuffle_epi32(state0, 0x1B);              /// FEBA
    state1 = _mm_shuffle_epi32(state1, 0xB1);           /// DCHG
    state0 = _mm_blend_epi16(tmp, state1, 0xF0);        /// DCBA
    state1 = _mm_alignr_epi8(state1, tmp, 8);           /// ABEF -> HGFE
    _mm_storeu_si128(reinterpret_cast<__m128i *>(state), state0);
    _mm_storeu_si128(reinterpret_cast<__m128i *>(state + 4), state1);
}

bool haveSHANI()
{
    unsigned eax = 0;
    unsigned ebx = 0;
    unsigned ecx = 0;
    unsigned edx = 0;
    if (!__get_cpuid_count(7, 0, &eax, &ebx, &ecx, &edx))
        return false;
    return (ebx & (1U << 29)) != 0;
}

void sha256Blocks(UInt32 * state, const UInt8 * data, size_t blocks)
{
    static const bool have_sha_ni = haveSHANI();
    if (have_sha_ni)
        sha256BlocksSHANI(state, data, blocks);
    else
        sha256BlocksGeneric(state, data, blocks);
}

#else

void sha256Blocks(UInt32 * state, const UInt8 * data, size_t blocks)
{
    sha256BlocksGeneric(state, data, blocks);
}

#endif

}


void SHA256::reset()
{
    static constexpr UInt32 initial[8] = {0x6A09E667, 0xBB67AE85, 0x3C6EF372, 0xA54FF53A, 0x510E527F, 0x9B05688C, 0x1F83D9AB, 0x5BE0CD19};
    memcpy(state, initial, sizeof(state));
    total_size = 0;
}

void SHA256::update(const UInt8 * data, size_t size)
{
    size_t buffered = total_size % 64;
    total_size += size;

    if (buffered)
    {
        size_t to_copy = std::min(size, 64 - buffered);
        memcpy(block + buffered, data, to_copy);
        data += to_copy;
        size -= to_copy;
        if (buffered + to_copy < 64)
            return;
        sha256Blocks(state, block, 1);
    }

    if (size >= 64)
    {
        sha256Blocks(state, data, size / 64);
        data += size - size % 64;
        size %= 64;
    }

    memcpy(block, data, size);
}

void SHA256::finish(UInt8 * digest)
{
    size_t buffered = total_size % 64;
    block[buffered] = 0x80;
    ++buffered;

    if (buffered > 56)
    {
        memset(block + buffered, 0, 64 - buffered);
        sha256Blocks(state, block, 1);
        buffered = 0;
    }

    memset(block + buffered, 0, 56 - buffered);
    UInt64 bits = total_size * 8;
    unalignedStoreBigEndian<UInt64>(block + 56, bits);
    sha256Blocks(state, block, 1);

    for (size_t i = 0; i < 8; ++i)
        unalignedStoreBigEndian<UInt32>(digest + 4 * i, state[i]);
}


size_t Check::size(UInt8 id)
{
    /// The sizes are fixed by the format for all the identifiers, including the reserved ones.
    static constexpr UInt8 sizes[MAX_ID + 1] = {0, 4, 4, 4, 8, 8, 8, 16, 16, 16, 32, 32, 32, 64, 64, 64};
    return id <= MAX_ID ? sizes[id] : 0;
}

bool Check::isSupported(UInt8 id)
{
    return id == static_cast<UInt8>(CheckType::None) || id == static_cast<UInt8>(CheckType::CRC32)
        || id == static_cast<UInt8>(CheckType::CRC64) || id == static_cast<UInt8>(CheckType::SHA256);
}

void Check::init(UInt8 id_)
{
    id = id_;
    crc32_value = 0;
    crc64_value = 0;
    if (id == static_cast<UInt8>(CheckType::SHA256))
        sha256.reset();
}

void Check::update(const UInt8 * data, size_t size)
{
    switch (static_cast<CheckType>(id))
    {
        case CheckType::CRC32:
            crc32_value = crc32(data, size, crc32_value);
            break;
        case CheckType::CRC64:
            crc64_value = crc64(data, size, crc64_value);
            break;
        case CheckType::SHA256:
            sha256.update(data, size);
            break;
        default:
            break;
    }
}

void Check::finish(UInt8 * out)
{
    switch (static_cast<CheckType>(id))
    {
        case CheckType::CRC32:
            unalignedStoreLittleEndian<UInt32>(out, crc32_value);
            break;
        case CheckType::CRC64:
            unalignedStoreLittleEndian<UInt64>(out, crc64_value);
            break;
        case CheckType::SHA256:
            sha256.finish(out);
            break;
        default:
            break;
    }
}

}
