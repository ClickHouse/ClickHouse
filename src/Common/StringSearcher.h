#pragma once

#include <base/types.h>

#include <Poco/Unicode.h>

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <memory>

#include <Common/TargetSpecific.h>


#ifdef __AVX2__
#    include <immintrin.h>
#endif

#if defined(__aarch64__) && defined(__ARM_NEON)
#    include <arm_neon.h>
#endif

#include <stringzilla/stringzilla.h>

namespace DB
{

/** Variants for searching a substring in a string.
  * In most cases, performance is less than Volnitsky (see Volnitsky.h).
  */

/// Case-sensitive searcher (delegates to StringZilla)
class CaseSensitiveStringSearcher final
{
    /// string to be searched for
    sz_cptr_t const needle;
    sz_cptr_t const needle_end;

public:
    template <typename CharT>
    requires (sizeof(CharT) == 1)
    CaseSensitiveStringSearcher(const CharT * needle_, size_t needle_size)
        : needle(reinterpret_cast<sz_cptr_t>(needle_))
        , needle_end(needle + needle_size)
    {
    }

    ALWAYS_INLINE bool compare(const UInt8 * /*haystack*/, const UInt8 * /*haystack_end*/, const UInt8 * pos) const
    {
        sz_cptr_t pos_cptr = reinterpret_cast<sz_cptr_t>(pos);
        size_t needle_size = needle_end - needle;

        if (needle_size < 32)
        {
            /// For short needles we can use a simple loop and avoid function calls and the mask preparation
            sz_cptr_t c = needle;
            while (c != needle_end && *c == *pos_cptr)
            {
                c++;
                pos_cptr++;
            }
            return c == needle_end;
        }
        return sz_equal(pos_cptr, needle, needle_size);
    }

    /// Returns the end of the match that `search` found at `pos`, or `nullptr` if it does not fit before `haystack_end`.
    ALWAYS_INLINE const UInt8 * matchEnd(const UInt8 * pos, const UInt8 * haystack_end) const
    {
        const size_t needle_size = needle_end - needle;
        return static_cast<size_t>(haystack_end - pos) >= needle_size ? pos + needle_size : nullptr;
    }

    const UInt8 * search(const UInt8 * haystack, const UInt8 * const haystack_end) const
    {
        if (needle == needle_end)
            return haystack;

        sz_cptr_t haystack_cptr = reinterpret_cast<sz_cptr_t>(haystack);
        size_t haystack_size = haystack_end - haystack;
        size_t needle_size = needle_end - needle;

        /// With few candidate positions a direct scan is cheaper than the dispatched sz_find call.
        /// Also covers needles longer than the haystack (the loop body never runs).
        if (haystack_size < needle_size + 8)
        {
            for (const UInt8 * pos = haystack; pos + needle_size <= haystack_end; ++pos)
            {
                sz_cptr_t c = needle;
                sz_cptr_t p = reinterpret_cast<sz_cptr_t>(pos);
                while (c != needle_end && *c == *p)
                {
                    ++c;
                    ++p;
                }
                if (c == needle_end)
                    return pos;
            }
            return haystack_end;
        }

        const char * res = sz_find(haystack_cptr, haystack_size, needle, needle_size);

        if (!res)
            return haystack_end;
        return reinterpret_cast<const UInt8 *>(res);
    }

    const UInt8 * search(const UInt8 * haystack, size_t haystack_size) const { return search(haystack, haystack + haystack_size); }
};

/// Case-insensitive ASCII searcher
class ASCIICaseInsensitiveStringSearcher final
{
private:
    /// string to be searched for
    const uint8_t * const needle;
    const uint8_t * const needle_end;
    /// lower and uppercase variants of the first character in `needle`
    uint8_t l = 0;
    uint8_t u = 0;

    /// ASCII-only case folding, branchless, unlike the locale-aware std::tolower/std::toupper.
    static uint8_t lowerASCII(uint8_t c) { return (c >= 'A' && c <= 'Z') ? (c | 0x20) : c; }
    static uint8_t upperASCII(uint8_t c) { return (c >= 'a' && c <= 'z') ? (c & ~0x20) : c; }

#if defined(__AVX2__) || (defined(__aarch64__) && defined(__ARM_NEON))
#ifdef __AVX2__
    using Vec = __m256i;
    static Vec vecLoad(const void * p) { return _mm256_loadu_si256(reinterpret_cast<const __m256i *>(p)); }
    static Vec vecCmpeq(Vec a, Vec b) { return _mm256_cmpeq_epi8(a, b); }
    static Vec vecOr(Vec a, Vec b) { return _mm256_or_si256(a, b); }
    static int vecMovemask(Vec v) { return _mm256_movemask_epi8(v); }
    static Vec vecSet1(uint8_t v) { return _mm256_set1_epi8(static_cast<int8_t>(v)); }
#elif defined(__aarch64__) && defined(__ARM_NEON)
    using Vec = uint8x16_t;
    static Vec vecLoad(const void * p) { return vld1q_u8(reinterpret_cast<const uint8_t *>(p)); }
    static Vec vecCmpeq(Vec a, Vec b) { return vceqq_u8(a, b); }
    static Vec vecOr(Vec a, Vec b) { return vorrq_u8(a, b); }
    static int vecMovemask(Vec v)
    {
        const uint8x16_t bitmask = {1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128};
        uint8x16_t masked = vandq_u8(v, bitmask);
        uint8x16_t paired = vpaddq_u8(masked, masked);
        paired = vpaddq_u8(paired, paired);
        paired = vpaddq_u8(paired, paired);
        return static_cast<int>(vgetq_lane_u16(vreinterpretq_u16_u8(paired), 0));
    }
    static Vec vecSet1(uint8_t v) { return vdupq_n_u8(v); }
#endif

    static constexpr size_t N = sizeof(Vec);
    /// All N cache bits set (needle fills the cache). Computed to be 32-bit safe (1u << 32 is UB).
    static constexpr uint32_t full_cache_mask = (N >= 32) ? 0xFFFFFFFFu : ((1u << N) - 1u);

    /// vectors filled with `l` and `u`, for determining leftmost position of the first symbol
    Vec patl, patu;
    /// lower and uppercase vectors of first N characters of `needle`
    Vec cachel{};
    Vec cacheu{};
    uint32_t cachemask = 0;
#endif

public:
    template <typename CharT>
    requires (sizeof(CharT) == 1)
    ASCIICaseInsensitiveStringSearcher(const CharT * needle_, size_t needle_size)
        : needle(reinterpret_cast<const uint8_t *>(needle_))
        , needle_end(needle + needle_size)
    {
        if (needle_size == 0)
            return;

        l = lowerASCII(*needle);
        u = upperASCII(*needle);

#if defined(__AVX2__) || (defined(__aarch64__) && defined(__ARM_NEON))
        patl = vecSet1(l);
        patu = vecSet1(u);

        /// Filled branchlessly: folding the zero padding is identity, so only the mask depends on the needle size.
        size_t cached_len = std::min(needle_size, N);
        uint8_t needle_bytes[N] = {};
        memcpy(needle_bytes, needle, cached_len);

        uint8_t cache_l_bytes[N];
        uint8_t cache_u_bytes[N];
        for (size_t i = 0; i < N; ++i)
        {
            cache_l_bytes[i] = lowerASCII(needle_bytes[i]);
            cache_u_bytes[i] = upperASCII(needle_bytes[i]);
        }

        cachel = vecLoad(cache_l_bytes);
        cacheu = vecLoad(cache_u_bytes);
        cachemask = (cached_len == N) ? full_cache_mask : ((1u << cached_len) - 1u);
#endif
    }

    ALWAYS_INLINE bool compare(const UInt8 * /*haystack*/, const UInt8 * haystack_end, const UInt8 * pos) const
    {
        if (needle == needle_end)
            return true;

#if defined(__AVX2__) || (defined(__aarch64__) && defined(__ARM_NEON))
        if (pos + N <= haystack_end)
        {
            const auto v_haystack = vecLoad(pos);
            const auto v_against_l = vecCmpeq(v_haystack, cachel);
            const auto v_against_u = vecCmpeq(v_haystack, cacheu);
            const auto v_against_l_or_u = vecOr(v_against_l, v_against_u);
            const uint32_t mask = static_cast<uint32_t>(vecMovemask(v_against_l_or_u));

            if (full_cache_mask == cachemask)
            {
                if (mask == cachemask)
                {
                    pos += N;
                    const auto * needle_pos = needle + N;

                    while (needle_pos < needle_end && pos < haystack_end && lowerASCII(*pos) == lowerASCII(*needle_pos))
                    {
                        ++pos;
                        ++needle_pos;
                    }

                    if (needle_pos == needle_end)
                        return true;
                }
            }
            else if ((mask & cachemask) == cachemask)
                return true;

            return false;
        }
#endif

        if (*pos == l || *pos == u)
        {
            ++pos;
            const auto * needle_pos = needle + 1;

            while (needle_pos < needle_end && pos < haystack_end && lowerASCII(*pos) == lowerASCII(*needle_pos))
            {
                ++pos;
                ++needle_pos;
            }

            if (needle_pos == needle_end)
                return true;
        }

        return false;
    }

    /// Returns the end of the match that `search` found at `pos`, or `nullptr` if it does not fit before `haystack_end`.
    ALWAYS_INLINE const UInt8 * matchEnd(const UInt8 * pos, const UInt8 * haystack_end) const
    {
        const size_t needle_size = needle_end - needle;
        return static_cast<size_t>(haystack_end - pos) >= needle_size ? pos + needle_size : nullptr;
    }

    const UInt8 * search(const UInt8 * haystack, const UInt8 * const haystack_end) const
    {
        if (needle == needle_end)
            return haystack;

        size_t haystack_size = haystack_end - haystack;
        size_t needle_size = needle_end - needle;

        /// With few candidate positions a scalar scan is cheaper than the SIMD kernel.
        /// Also covers needles longer than the haystack (the loop body never runs).
        if (haystack_size < needle_size + 16)
        {
            for (const UInt8 * pos = haystack; pos + needle_size <= haystack_end; ++pos)
            {
                if (*pos == l || *pos == u)
                {
                    const uint8_t * haystack_pos = reinterpret_cast<const uint8_t *>(pos) + 1;
                    const uint8_t * needle_pos = needle + 1;
                    while (needle_pos != needle_end && lowerASCII(*haystack_pos) == lowerASCII(*needle_pos))
                    {
                        ++haystack_pos;
                        ++needle_pos;
                    }
                    if (needle_pos == needle_end)
                        return pos;
                }
            }
            return haystack_end;
        }

        const UInt8 * const last_start = haystack_end - needle_size;
        while (haystack <= last_start)
        {
#if defined(__AVX2__) || (defined(__aarch64__) && defined(__ARM_NEON))
            if (haystack + N <= haystack_end)
            {
                const auto v_haystack = vecLoad(haystack);
                const auto v_against_l = vecCmpeq(v_haystack, patl);
                const auto v_against_u = vecCmpeq(v_haystack, patu);
                const auto v_against_l_or_u = vecOr(v_against_l, v_against_u);

                const uint32_t mask = static_cast<uint32_t>(vecMovemask(v_against_l_or_u));

                if (mask == 0)
                {
                    haystack += N;
                    continue;
                }

                const auto offset = __builtin_ctz(mask);
                haystack += offset;
                if (haystack > last_start)
                    return haystack_end;

                if (haystack + N <= haystack_end)
                {
                    const auto v_haystack_offset = vecLoad(haystack);
                    const auto v_against_l_offset = vecCmpeq(v_haystack_offset, cachel);
                    const auto v_against_u_offset = vecCmpeq(v_haystack_offset, cacheu);
                    const auto v_against_l_or_u_offset = vecOr(v_against_l_offset, v_against_u_offset);
                    const uint32_t mask_offset = static_cast<uint32_t>(vecMovemask(v_against_l_or_u_offset));

                    if (full_cache_mask == cachemask)
                    {
                        if (mask_offset == cachemask)
                        {
                            const auto * haystack_pos = haystack + N;
                            const auto * needle_pos = needle + N;

                            while (haystack_pos < haystack_end && needle_pos < needle_end
                                   && lowerASCII(*haystack_pos) == lowerASCII(*needle_pos))
                            {
                                ++haystack_pos;
                                ++needle_pos;
                            }

                            if (needle_pos == needle_end)
                                return haystack;
                        }
                    }
                    else if ((mask_offset & cachemask) == cachemask)
                        return haystack;

                    ++haystack;
                    continue;
                }
            }
#endif

            if (*haystack == l || *haystack == u)
            {
                const auto * haystack_pos = haystack + 1;
                const auto * needle_pos = needle + 1;

                while (haystack_pos < haystack_end && needle_pos < needle_end && lowerASCII(*haystack_pos) == lowerASCII(*needle_pos))
                {
                    ++haystack_pos;
                    ++needle_pos;
                }

                if (needle_pos == needle_end)
                    return haystack;
            }

            ++haystack;
        }

        return haystack_end;
    }

    const UInt8 * search(const UInt8 * haystack, size_t haystack_size) const { return search(haystack, haystack + haystack_size); }
};


/// Case-insensitive UTF-8 matching: a haystack code point `c` matches a needle code point `n` iff
/// `utf8CaseFold(c) == utf8CaseFold(n)`. This is `Poco::Unicode::toLower`, except that the compatibility signs
/// KELVIN SIGN, ANGSTROM SIGN, OHM SIGN and GREEK CAPITAL LETTER THETA SYMBOL are not folded to their letters:
/// each of them matches only itself.
inline int utf8CaseFold(int cp)
{
    switch (cp)
    {
        case 0x212A:
        case 0x212B:
        case 0x2126:
        case 0x03F4: return cp;
        default: return Poco::Unicode::toLower(cp);
    }
}

/// The upper case counterpart of `cp` for the first-byte and SIMD filters, together with `utf8CaseFold(cp)`
/// it covers every code point `c` with `utf8CaseFold(c) == utf8CaseFold(cp)`.
/// Differs from `Poco::Unicode::toUpper` for the Greek letters whose upper case is a different code point there.
inline int utf8CaseUpper(int cp)
{
    switch (cp)
    {
        case 0x212A:
        case 0x212B:
        case 0x2126:
        case 0x03F4: return cp;
        case 0x03B9: return 0x0399;
        case 0x03BC: return 0x039C;
        default: return Poco::Unicode::toUpper(cp);
    }
}

/// Case-insensitive UTF-8 searcher, provided by the Default impl on every target (AVX2 on x86 when the
/// build targets it, NEON on ARM, scalar otherwise). Folding is one code point at a time via
/// `utf8CaseFold`, so results are identical across CPUs.

/// Default (Poco-based) implementation. The SIMD cache path is used whenever AVX2 or ARM NEON is available
/// at the build's baseline ISA, mirroring the ASCII searcher above; below that it is scalar.
/// Declared directly (not via DECLARE_DEFAULT_CODE) because the class uses #ifdef for its SIMD members.
namespace TargetSpecific::Default
{

class UTF8CaseInsensitiveSearcherImpl
{
private:
    using UTF8SequenceBuffer = uint8_t[6];

    const uint8_t * const needle;
    const size_t needle_size;
    const uint8_t * const needle_end = needle + needle_size;
    /// A match covers exactly one haystack code point per needle code point (a needle that is not valid UTF-8 never matches).
    const size_t needle_code_points;
    bool first_needle_symbol_is_ascii = false;
    uint8_t l = 0;
    uint8_t u = 0;

#if defined(__AVX2__) || (defined(__aarch64__) && defined(__ARM_NEON))
#ifdef __AVX2__
    using Vec = __m256i;
    static Vec vecLoad(const void * p) { return _mm256_loadu_si256(reinterpret_cast<const __m256i *>(p)); }
    static Vec vecCmpeq(Vec a, Vec b) { return _mm256_cmpeq_epi8(a, b); }
    static Vec vecOr(Vec a, Vec b) { return _mm256_or_si256(a, b); }
    static int vecMovemask(Vec v) { return _mm256_movemask_epi8(v); }
    static Vec vecSet1(uint8_t v) { return _mm256_set1_epi8(static_cast<int8_t>(v)); }
#elif defined(__aarch64__) && defined(__ARM_NEON)
    using Vec = uint8x16_t;
    static Vec vecLoad(const void * p) { return vld1q_u8(reinterpret_cast<const uint8_t *>(p)); }
    static Vec vecCmpeq(Vec a, Vec b) { return vceqq_u8(a, b); }
    static Vec vecOr(Vec a, Vec b) { return vorrq_u8(a, b); }
    static int vecMovemask(Vec v)
    {
        const uint8x16_t bitmask = {1, 2, 4, 8, 16, 32, 64, 128, 1, 2, 4, 8, 16, 32, 64, 128};
        uint8x16_t masked = vandq_u8(v, bitmask);
        uint8x16_t paired = vpaddq_u8(masked, masked);
        paired = vpaddq_u8(paired, paired);
        paired = vpaddq_u8(paired, paired);
        return static_cast<int>(vgetq_lane_u16(vreinterpretq_u16_u8(paired), 0));
    }
    static Vec vecSet1(uint8_t v) { return vdupq_n_u8(v); }
#endif

    Vec patl;
    Vec patu;
    Vec cachel{};
    Vec cacheu{};
    uint32_t cachemask = 0;
    size_t cache_valid_len = 0;
    size_t cache_actual_len = 0;
#endif

    bool force_fallback = false;

public:
    UTF8CaseInsensitiveSearcherImpl(const UInt8 * needle_, size_t needle_size_);

    bool compareTrivial(const UInt8 * haystack_pos, const UInt8 * haystack_end, const uint8_t * needle_pos) const;
    bool compare(const UInt8 * haystack, const UInt8 * haystack_end, const UInt8 * pos) const;
    const UInt8 * matchEnd(const UInt8 * pos, const UInt8 * haystack_end) const;
    const UInt8 * search(const UInt8 * haystack, const UInt8 * haystack_end) const;
};

}

/// Case-insensitive UTF-8 searcher. The Default impl serves every target (AVX2 on x86, NEON on ARM,
/// scalar otherwise) and folds one code point at a time via `utf8CaseFold`, so results are
/// identical across CPUs. StringZilla is not used here: its UTF-8 case-insensitive routines apply full
/// Unicode case folding (e.g. `ß` == `ss`, `ﬃ` == `ffi`) and can return matches whose byte length differs
/// from the needle, which diverges from the one-code-point contract and breaks length-based callers.
class UTF8CaseInsensitiveStringSearcher final
{
private:
    TargetSpecific::Default::UTF8CaseInsensitiveSearcherImpl impl;

public:
    UTF8CaseInsensitiveStringSearcher(const UInt8 * needle_, size_t needle_size)
        : impl(needle_, needle_size)
    {
    }

    ALWAYS_INLINE bool compare(const UInt8 * haystack, const UInt8 * haystack_end, const UInt8 * pos) const
    {
        return impl.compare(haystack, haystack_end, pos);
    }

    /// Returns the end of the match starting at `pos`, or `nullptr` if there is none. The match can be shorter
    /// or longer than the needle in bytes.
    const UInt8 * matchEnd(const UInt8 * pos, const UInt8 * haystack_end) const { return impl.matchEnd(pos, haystack_end); }

    const UInt8 * search(const UInt8 * haystack, const UInt8 * const haystack_end) const
    {
        return impl.search(haystack, haystack_end);
    }

    const UInt8 * search(const UInt8 * haystack, size_t haystack_size) const { return search(haystack, haystack + haystack_size); }
};

/// A match is at most this many bytes per needle byte, since a UTF-8 code point has at most 4 bytes.
constexpr size_t MAX_MATCH_BYTES_PER_NEEDLE_BYTE = 4;

/// True if the match that `searcher` found at `pos` ends before `row_end`. Skips `matchEnd` when the row is long enough.
template <typename Searcher>
ALWAYS_INLINE bool matchFitsInRow(const Searcher & searcher, const UInt8 * pos, const UInt8 * row_end, size_t needle_size)
{
    return static_cast<size_t>(row_end - pos) >= MAX_MATCH_BYTES_PER_NEEDLE_BYTE * needle_size || searcher.matchEnd(pos, row_end) != nullptr;
}

}
