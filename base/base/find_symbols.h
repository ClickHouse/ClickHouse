#pragma once

#include <cstdint>
#include <string>
#include <array>
#include <string_view>

#if defined(__SSE2__)
    #include <emmintrin.h>
#endif
#if defined(__SSE4_2__)
    #include <nmmintrin.h>
#endif

/// No <arm_neon.h> or <arm_sve.h> here: this header is included by thousands of translation units, and the two
/// headers are ~4 MB of preprocessed text, which every build has to preprocess (and a compiler cache to hash) for
/// each of them. The NEON code below uses clang vector extensions, which compile to the same instructions, and the
/// SVE2 code is out of line in find_symbols.cpp.

/// SVE2 is detected at runtime with `__builtin_cpu_supports`, which reads the feature bits that compiler-rt
/// fills from `AT_HWCAP2` before any constructor of the program runs. Linux and FreeBSD only, like the SVE
/// dispatch in `TargetSpecific.h`: Darwin has no SVE.
#if defined(__aarch64__) && defined(__clang__) && (defined(__linux__) || defined(__FreeBSD__))
    #define FIND_SYMBOLS_USE_SVE2 1
#else
    #define FIND_SYMBOLS_USE_SVE2 0
#endif


/** find_first_symbols<c1, c2, ...>(begin, end):
  *
  * Allow to search for next character from the set of 'symbols...' in a string.
  * It is similar to 'strpbrk', 'strcspn' (and 'strchr', 'memchr' in the case of one symbol and '\0'),
  * but with the following differences:
  * - works with any memory ranges, including containing zero bytes;
  * - doesn't require terminating zero byte: end of memory range is passed explicitly;
  * - if not found, returns pointer to end instead of nullptr;
  * - maximum number of symbols to search is 16.
  *
  * Uses SSE 2 in case of small number of symbols for search and SSE 4.2 in the case of large number of symbols,
  *  that have more than 2x performance advantage over trivial loop
  *  in the case of parsing tab-separated dump with (probably escaped) string fields.
  * In the case of parsing tab separated dump with short strings, there is no performance degradation over trivial loop.
  *
  * Note: the optimal threshold to choose between SSE 2 and SSE 4.2 may depend on CPU model.
  *
  * On AArch64 uses NEON, or SVE2 `MATCH` (the equivalent of SSE 4.2 `pcmpestri`) when the CPU supports it.
  *
  * find_last_symbols_or_null<c1, c2, ...>(begin, end):
  *
  * Allow to search for the last matching character in a string.
  * If no such characters, returns nullptr.
  *
  * count_symbols<c1, c2, ...>(begin, end):
  *
  * Count the number of symbols of the set in a string.
  */

namespace detail
{
template <char ...chars> constexpr bool is_in(char x) { return ((x == chars) || ...); } // NOLINT(misc-redundant-expression)

#if defined(__SSE2__)
template <char s0>
inline __m128i mm_is_in(__m128i bytes)
{
    __m128i eq0 = _mm_cmpeq_epi8(bytes, _mm_set1_epi8(s0));
    return eq0;
}

template <char s0, char s1, char... tail>
inline __m128i mm_is_in(__m128i bytes)
{
    __m128i eq0 = _mm_cmpeq_epi8(bytes, _mm_set1_epi8(s0));
    __m128i eq = mm_is_in<s1, tail...>(bytes);
    return _mm_or_si128(eq0, eq);
}

#endif

#if defined(__aarch64__)
/// On AArch64 we use NEON, written with clang vector extensions instead of the intrinsics of <arm_neon.h>
/// (see the top of the file): `==` is `cmeq`, `|` is `orr`, `~` is `mvn`, and the shift-and-narrow in
/// `neon_to_bitmask` is `shrn`.
using NeonBytes = uint8_t __attribute__((vector_size(16)));
using NeonHalves = uint16_t __attribute__((vector_size(16)));
using NeonNibbles = uint8_t __attribute__((vector_size(8)));

inline NeonBytes neon_load(const char * p)
{
    NeonBytes res;
    __builtin_memcpy(&res, p, sizeof(res));
    return res;
}

/// There is no direct equivalent of pmovmskb, so we
/// use the well-known shrn-by-4 trick to compress a 16-byte vector of all-0/all-1
/// bytes into a 64-bit value where each input byte is represented by a 4-bit
/// nibble. The position of the lowest (or highest) matching byte is then
/// recovered as `__builtin_ctzll(mask) >> 2` (or `__builtin_clzll(mask) >> 2`).
template <char s0>
inline NeonBytes neon_is_in(NeonBytes bytes)
{
    return __builtin_bit_cast(NeonBytes, bytes == static_cast<uint8_t>(s0));
}

template <char s0, char s1, char... tail>
inline NeonBytes neon_is_in(NeonBytes bytes)
{
    NeonBytes eq0 = __builtin_bit_cast(NeonBytes, bytes == static_cast<uint8_t>(s0));
    NeonBytes eq = neon_is_in<s1, tail...>(bytes);
    return eq0 | eq;
}

/// Compresses a 16-byte all-0/all-1 vector into a 64-bit value where each input
/// byte occupies a 4-bit nibble (all bits set if matched, all clear otherwise).
inline uint64_t neon_to_bitmask(NeonBytes eq)
{
    NeonHalves halves = __builtin_bit_cast(NeonHalves, eq) >> 4;
    return __builtin_bit_cast(uint64_t, __builtin_convertvector(halves, NeonNibbles));
}
#endif

template <bool positive>
constexpr bool maybe_negate(bool x) { return x == positive; }

template <bool positive>
constexpr uint16_t maybe_negate(uint16_t x)
{
    if constexpr (positive)
        return x;
    else
        return static_cast<uint16_t>(~x);
}

#if defined(__aarch64__)
template <bool positive>
inline NeonBytes maybe_negate(NeonBytes x)
{
    if constexpr (positive)
        return x;
    else
        return ~x;
}
#endif

enum class ReturnMode : uint8_t
{
    End,
    Nullptr,
};


#if FIND_SYMBOLS_USE_SVE2
/// SVE2 `MATCH` compares every byte with a set of up to 16 bytes in one instruction, so unlike the NEON
/// body below its cost does not grow with the number of symbols. Defined in find_symbols.cpp, the only file
/// that includes <arm_sve.h>. `set` is 16 bytes; returns the first byte of [begin, end) that is in the set
/// (`_match`) or not in the set (`_nmatch`), or `not_found`. Call only if the CPU supports SVE2.
const char * find_first_symbols_sve2_match(const char * begin, const char * end, const uint8_t * set, const char * not_found);
const char * find_first_symbols_sve2_nmatch(const char * begin, const char * end, const uint8_t * set, const char * not_found);

/// Unused slots repeat the first symbol: padding with zero bytes would make `MATCH` find zero bytes.
template <char... symbols>
alignas(16) inline constexpr std::array<uint8_t, 16> sve2_symbols_set = []
{
    constexpr char symbols_array[] = {symbols...};
    std::array<uint8_t, 16> res{};
    for (size_t i = 0; i < res.size(); ++i)
        res[i] = static_cast<uint8_t>(symbols_array[i % sizeof...(symbols)]);
    return res;
}();

template <bool positive, ReturnMode return_mode, char... symbols>
inline const char * find_first_symbols_sve2(const char * const begin, const char * const end)
    requires(sizeof...(symbols) > 0)
{
    const char * not_found = return_mode == ReturnMode::End ? end : nullptr;
    if constexpr (positive)
        return find_first_symbols_sve2_match(begin, end, sve2_symbols_set<symbols...>.data(), not_found);
    else
        return find_first_symbols_sve2_nmatch(begin, end, sve2_symbols_set<symbols...>.data(), not_found);
}
#endif

#if defined(__aarch64__)
/// NEON body for long haystacks (>= 16 bytes), kept out-of-line so the inline
/// dispatcher above stays small enough for the compiler to keep auto-vectorising
/// the scalar fast path and avoid extra branches in callers that handle one
/// short string per row (e.g. `trim`).
template <bool positive, ReturnMode return_mode, char... symbols>
[[gnu::noinline]] const char * find_first_symbols_neon_long(const char * pos, const char * const end)
{
    /// Many callers (CSV/TSV/JSON format readers, URL parsers) find a
    /// match within the first few bytes of the haystack. In that case the
    /// per-iteration NEON cost (load + 3-4 vceqq + vorrq + shrn + ctz)
    /// exceeds what a handful of byte compares would do, so an unguarded
    /// SIMD body regresses such workloads. An 8-byte scalar pre-check
    /// covers the common short-distance hit and leaves the SIMD body for
    /// the sparse case.
    if (maybe_negate<positive>(is_in<symbols...>(pos[0]))) return pos;
    if (maybe_negate<positive>(is_in<symbols...>(pos[1]))) return pos + 1;
    if (maybe_negate<positive>(is_in<symbols...>(pos[2]))) return pos + 2;
    if (maybe_negate<positive>(is_in<symbols...>(pos[3]))) return pos + 3;
    if (maybe_negate<positive>(is_in<symbols...>(pos[4]))) return pos + 4;
    if (maybe_negate<positive>(is_in<symbols...>(pos[5]))) return pos + 5;
    if (maybe_negate<positive>(is_in<symbols...>(pos[6]))) return pos + 6;
    if (maybe_negate<positive>(is_in<symbols...>(pos[7]))) return pos + 7;
    pos += 8;

#if FIND_SYMBOLS_USE_SVE2
    /// Like the SSE 4.2 threshold on x86: for up to 3 symbols the NEON loop below needs about as many
    /// compares as `MATCH`, and the out-of-line call, the feature check and the load of the set make
    /// SVE2 slower for short haystacks and early matches. Measured on Graviton 4.
    if constexpr (sizeof...(symbols) >= 4)
        if (__builtin_cpu_supports("sve2"))
            return find_first_symbols_sve2<positive, return_mode, symbols...>(pos, end);
#endif

    for (; pos + 15 < end; pos += 16)
    {
        NeonBytes bytes = neon_load(pos);

        NeonBytes eq = maybe_negate<positive>(neon_is_in<symbols...>(bytes));

        uint64_t bit_mask = neon_to_bitmask(eq);
        if (bit_mask)
            return pos + (__builtin_ctzll(bit_mask) >> 2);
    }

    for (; pos < end; ++pos)
        if (maybe_negate<positive>(is_in<symbols...>(*pos)))
            return pos;

    return return_mode == ReturnMode::End ? end : nullptr;
}
#endif


template <bool positive, ReturnMode return_mode, char... symbols>
inline const char * find_first_symbols_sse2(const char * const begin, const char * const end)
{
    const char * pos = begin;

#if defined(__SSE2__)
    for (; pos + 15 < end; pos += 16)
    {
        __m128i bytes = _mm_loadu_si128(reinterpret_cast<const __m128i *>(pos));

        __m128i eq = mm_is_in<symbols...>(bytes);

        uint16_t bit_mask = maybe_negate<positive>(uint16_t(_mm_movemask_epi8(eq)));
        if (bit_mask)
            return pos + __builtin_ctz(bit_mask);
    }
#elif defined(__aarch64__)
    /// Short haystacks (< 16 bytes) dominate many callers (e.g. `trim` on
    /// `toString(number)`). Tail-call the out-of-line NEON helper so the
    /// inline body collapses to the original scalar loop on master.
    if (end - begin >= 16) [[unlikely]]
        return find_first_symbols_neon_long<positive, return_mode, symbols...>(begin, end);
#endif

    for (; pos < end; ++pos)
        if (maybe_negate<positive>(is_in<symbols...>(*pos)))
            return pos;

    return return_mode == ReturnMode::End ? end : nullptr;
}

#if defined(__aarch64__)
/// See the forward variant above. Out-of-lined for the same reason.
/// Always returns either a matching pointer or `nullptr`; the inline caller
/// translates `nullptr` to `end` when `return_mode == End`.
template <bool positive, char... symbols>
[[gnu::noinline]] const char * find_last_symbols_neon_long(const char * const begin, const char * pos)
{
    if (maybe_negate<positive>(is_in<symbols...>(pos[-1]))) return pos - 1;
    if (maybe_negate<positive>(is_in<symbols...>(pos[-2]))) return pos - 2;
    if (maybe_negate<positive>(is_in<symbols...>(pos[-3]))) return pos - 3;
    if (maybe_negate<positive>(is_in<symbols...>(pos[-4]))) return pos - 4;
    if (maybe_negate<positive>(is_in<symbols...>(pos[-5]))) return pos - 5;
    if (maybe_negate<positive>(is_in<symbols...>(pos[-6]))) return pos - 6;
    if (maybe_negate<positive>(is_in<symbols...>(pos[-7]))) return pos - 7;
    if (maybe_negate<positive>(is_in<symbols...>(pos[-8]))) return pos - 8;
    pos -= 8;

    for (; pos - 16 >= begin; pos -= 16)
    {
        NeonBytes bytes = neon_load(pos - 16);

        NeonBytes eq = maybe_negate<positive>(neon_is_in<symbols...>(bytes));

        uint64_t bit_mask = neon_to_bitmask(eq);
        if (bit_mask)
            return pos - 1 - (__builtin_clzll(bit_mask) >> 2);
    }

    --pos;
    for (; pos >= begin; --pos)
        if (maybe_negate<positive>(is_in<symbols...>(*pos)))
            return pos;

    return nullptr;
}
#endif


template <bool positive, ReturnMode return_mode, char... symbols>
inline const char * find_last_symbols_sse2(const char * const begin, const char * const end)
{
    const char * pos = end;

#if defined(__SSE2__)
    for (; pos - 16 >= begin; pos -= 16)     /// Assuming the pointer cannot overflow. Assuming we can compare these pointers.
    {
        __m128i bytes = _mm_loadu_si128(reinterpret_cast<const __m128i *>(pos - 16));

        __m128i eq = mm_is_in<symbols...>(bytes);

        uint16_t bit_mask = maybe_negate<positive>(uint16_t(_mm_movemask_epi8(eq)));
        if (bit_mask)
            return pos - 1 - (__builtin_clz(bit_mask) - 16);    /// because __builtin_clz works with mask as uint32.
    }
#elif defined(__aarch64__)
    if (end - begin >= 16) [[unlikely]]
    {
        const char * found = find_last_symbols_neon_long<positive, symbols...>(begin, end);
        if (found)
            return found;
        return return_mode == ReturnMode::End ? end : nullptr;
    }
#endif

    --pos;
    for (; pos >= begin; --pos)
        if (maybe_negate<positive>(is_in<symbols...>(*pos)))
            return pos;

    return return_mode == ReturnMode::End ? end : nullptr;
}

template <bool positive, ReturnMode return_mode, size_t num_chars,
    char c01,     char c02 = 0, char c03 = 0, char c04 = 0,
    char c05 = 0, char c06 = 0, char c07 = 0, char c08 = 0,
    char c09 = 0, char c10 = 0, char c11 = 0, char c12 = 0,
    char c13 = 0, char c14 = 0, char c15 = 0, char c16 = 0>
inline const char * find_first_symbols_sse42(const char * const begin, const char * const end)
{
    const char * pos = begin;

#if defined(__SSE4_2__)
    constexpr int mode = _SIDD_UBYTE_OPS | _SIDD_CMP_EQUAL_ANY | _SIDD_LEAST_SIGNIFICANT;  // NOLINT(misc-redundant-expression)

    __m128i set = _mm_setr_epi8(c01, c02, c03, c04, c05, c06, c07, c08, c09, c10, c11, c12, c13, c14, c15, c16);

    for (; pos + 15 < end; pos += 16)
    {
        __m128i bytes = _mm_loadu_si128(reinterpret_cast<const __m128i *>(pos));

        if constexpr (positive)
        {
            if (_mm_cmpestrc(set, num_chars, bytes, 16, mode))
                return pos + _mm_cmpestri(set, num_chars, bytes, 16, mode);
        }
        else
        {
            if (_mm_cmpestrc(set, num_chars, bytes, 16, mode | _SIDD_NEGATIVE_POLARITY))
                return pos + _mm_cmpestri(set, num_chars, bytes, 16, mode | _SIDD_NEGATIVE_POLARITY);
        }
    }
#endif

    for (; pos < end; ++pos)
        if (   (num_chars == 1 && maybe_negate<positive>(is_in<c01>(*pos)))
            || (num_chars == 2 && maybe_negate<positive>(is_in<c01, c02>(*pos)))
            || (num_chars == 3 && maybe_negate<positive>(is_in<c01, c02, c03>(*pos)))
            || (num_chars == 4 && maybe_negate<positive>(is_in<c01, c02, c03, c04>(*pos)))
            || (num_chars == 5 && maybe_negate<positive>(is_in<c01, c02, c03, c04, c05>(*pos)))
            || (num_chars == 6 && maybe_negate<positive>(is_in<c01, c02, c03, c04, c05, c06>(*pos)))
            || (num_chars == 7 && maybe_negate<positive>(is_in<c01, c02, c03, c04, c05, c06, c07>(*pos)))
            || (num_chars == 8 && maybe_negate<positive>(is_in<c01, c02, c03, c04, c05, c06, c07, c08>(*pos)))
            || (num_chars == 9 && maybe_negate<positive>(is_in<c01, c02, c03, c04, c05, c06, c07, c08, c09>(*pos)))
            || (num_chars == 10 && maybe_negate<positive>(is_in<c01, c02, c03, c04, c05, c06, c07, c08, c09, c10>(*pos)))
            || (num_chars == 11 && maybe_negate<positive>(is_in<c01, c02, c03, c04, c05, c06, c07, c08, c09, c10, c11>(*pos)))
            || (num_chars == 12 && maybe_negate<positive>(is_in<c01, c02, c03, c04, c05, c06, c07, c08, c09, c10, c11, c12>(*pos)))
            || (num_chars == 13 && maybe_negate<positive>(is_in<c01, c02, c03, c04, c05, c06, c07, c08, c09, c10, c11, c12, c13>(*pos)))
            || (num_chars == 14 && maybe_negate<positive>(is_in<c01, c02, c03, c04, c05, c06, c07, c08, c09, c10, c11, c12, c13, c14>(*pos)))
            || (num_chars == 15 && maybe_negate<positive>(is_in<c01, c02, c03, c04, c05, c06, c07, c08, c09, c10, c11, c12, c13, c14, c15>(*pos)))
            || (num_chars == 16 && maybe_negate<positive>(is_in<c01, c02, c03, c04, c05, c06, c07, c08, c09, c10, c11, c12, c13, c14, c15, c16>(*pos))))
            return pos;
    return return_mode == ReturnMode::End ? end : nullptr;
}

/// NOTE No SSE 4.2 implementation for find_last_symbols_or_null. Not worth to do.

template <bool positive, ReturnMode return_mode, char... symbols>
inline const char * find_first_symbols_dispatch(const char * begin, const char * end)
    requires(0 <= sizeof...(symbols) && sizeof...(symbols) <= 16)
{
#if defined(__SSE4_2__)
    if (sizeof...(symbols) >= 5)
        return find_first_symbols_sse42<positive, return_mode, sizeof...(symbols), symbols...>(begin, end);
#endif
    return find_first_symbols_sse2<positive, return_mode, symbols...>(begin, end);
}

template <bool positive, ReturnMode return_mode, char... symbols>
inline const char * find_last_symbols_dispatch(const char * begin, const char * end)
    requires(0 <= sizeof...(symbols) && sizeof...(symbols) <= 16)
{
    return find_last_symbols_sse2<positive, return_mode, symbols...>(begin, end);
}

}


template <char... symbols>
inline const char * find_first_symbols(const char * begin, const char * end)
{
    return detail::find_first_symbols_dispatch<true, detail::ReturnMode::End, symbols...>(begin, end);
}

/// Returning non const result for non const arguments.
/// It is convenient when you are using this function to iterate through non-const buffer.
template <char... symbols>
inline char * find_first_symbols(char * begin, char * end)
{
    return const_cast<char *>(detail::find_first_symbols_dispatch<true, detail::ReturnMode::End, symbols...>(begin, end));
}

template <char... symbols>
inline const char * find_first_not_symbols(const char * begin, const char * end)
{
    return detail::find_first_symbols_dispatch<false, detail::ReturnMode::End, symbols...>(begin, end);
}

template <char... symbols>
inline char * find_first_not_symbols(char * begin, char * end)
{
    return const_cast<char *>(detail::find_first_symbols_dispatch<false, detail::ReturnMode::End, symbols...>(begin, end));
}

template <char... symbols>
inline const char * find_first_symbols_or_null(const char * begin, const char * end)
{
    return detail::find_first_symbols_dispatch<true, detail::ReturnMode::Nullptr, symbols...>(begin, end);
}

template <char... symbols>
inline char * find_first_symbols_or_null(char * begin, char * end)
{
    return const_cast<char *>(detail::find_first_symbols_dispatch<true, detail::ReturnMode::Nullptr, symbols...>(begin, end));
}

template <char... symbols>
inline const char * find_first_not_symbols_or_null(const char * begin, const char * end)
{
    return detail::find_first_symbols_dispatch<false, detail::ReturnMode::Nullptr, symbols...>(begin, end);
}

template <char... symbols>
inline char * find_first_not_symbols_or_null(char * begin, char * end)
{
    return const_cast<char *>(detail::find_first_symbols_dispatch<false, detail::ReturnMode::Nullptr, symbols...>(begin, end));
}

template <char... symbols>
inline const char * find_last_symbols_or_null(const char * begin, const char * end)
{
    return detail::find_last_symbols_dispatch<true, detail::ReturnMode::Nullptr, symbols...>(begin, end);
}

template <char... symbols>
inline char * find_last_symbols_or_null(char * begin, char * end)
{
    return const_cast<char *>(detail::find_last_symbols_dispatch<true, detail::ReturnMode::Nullptr, symbols...>(begin, end));
}

template <char... symbols>
inline const char * find_last_not_symbols_or_null(const char * begin, const char * end)
{
    return detail::find_last_symbols_dispatch<false, detail::ReturnMode::Nullptr, symbols...>(begin, end);
}

template <char... symbols>
inline char * find_last_not_symbols_or_null(char * begin, char * end)
{
    return const_cast<char *>(detail::find_last_symbols_dispatch<false, detail::ReturnMode::Nullptr, symbols...>(begin, end));
}

template <char... symbols>
inline size_t count_symbols(const char * begin, const char * end)
{
    size_t res = 0;
    for (const auto * ptr = begin; ptr < end; ++ptr)
        res += detail::is_in<symbols...>(*ptr);
    return res;
}


/// Split `what` by any of `symbols`, appending the tokens to `to`. Slightly resembles `splitByAnyOf` from `Common/StringUtils.h`,
/// but does not clear `to`, gives no tokens for an empty string and no empty token after a trailing separator,
/// and with `token_compress` skips all empty tokens.
template <char... symbols, typename To>
inline To & splitInto(To & to, std::string_view what, bool token_compress = false)
{
    const char * pos = what.data();
    const char * end = pos + what.size();
    while (pos < end)
    {
        const char * delimiter_or_end = find_first_symbols<symbols...>(pos, end);

        if (!token_compress || pos < delimiter_or_end)
            to.emplace_back(pos, delimiter_or_end - pos);

        if (delimiter_or_end < end)
            pos = delimiter_or_end + 1;
        else
            pos = delimiter_or_end;
    }

    return to;
}
