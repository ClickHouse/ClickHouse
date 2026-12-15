#pragma once

#include <algorithm>
#include <cstring>
#include <optional>
#include <string>
#include <string_view>
#include <base/types.h>
#include <Common/BitHelpers.h>


namespace DB
{


namespace UTF8
{

static const UInt8 CONTINUATION_OCTET_MASK = 0b11000000u;
static const UInt8 CONTINUATION_OCTET = 0b10000000u;

/// return true if `octet` binary repr starts with 10 (octet is a UTF-8 sequence continuation)
inline bool isContinuationOctet(const UInt8 octet)
{
    return (octet & CONTINUATION_OCTET_MASK) == CONTINUATION_OCTET;
}

/// moves `s` backward until either first non-continuation octet or begin
inline void syncBackward(const UInt8 * & s, const UInt8 * const begin)
{
    while (isContinuationOctet(*s) && s > begin)
        --s;
}

/// moves `s` forward until either first non-continuation octet or string end is met
inline void syncForward(const UInt8 * & s, const UInt8 * const end)
{
    while (s < end && isContinuationOctet(*s))
        ++s;
}

/// returns UTF-8 code point sequence length judging by it's first octet
inline size_t seqLength(const UInt8 first_octet)
{
    if (first_octet < 0x80 || first_octet >= 0xF8)  /// The specs of UTF-8.
        return 1;

    const size_t bits = 8;
    const auto first_zero = bitScanReverse(static_cast<UInt8>(~first_octet));

    return bits - 1 - first_zero;
}

/// Whether `[bytes, bytes + length)` is one well-formed UTF-8 sequence, with `length` taken from its first byte
/// (`seqLength` or `length_of_utf8_sequence`). Plain comparisons, so that it inlines without jump tables.
inline bool isLegalSequence(const UInt8 * bytes, size_t length)
{
    if (length < 1 || length > 4)
        return false;

    const UInt8 first = bytes[0];
    bool legal = !(first >= 0x80 && first < 0xC2) && first <= 0xF4;
    if (length >= 2)
    {
        /// The range of the second byte depends on the first one: no overlong or surrogate forms, nothing above U+10FFFF.
        const UInt8 low = first == 0xE0 ? 0xA0 : (first == 0xF0 ? 0x90 : 0x80);
        const UInt8 high = first == 0xED ? 0x9F : (first == 0xF4 ? 0x8F : 0xBF);
        legal &= bytes[1] >= low && bytes[1] <= high;
    }
    if (length >= 3)
        legal &= isContinuationOctet(bytes[2]);
    if (length == 4)
        legal &= isContinuationOctet(bytes[3]);
    return legal;
}

/// Every byte except a continuation byte (`0b10xxxxxx`) starts a code point: as signed bytes, those above `0xBF`.
inline size_t countCodePoints(const UInt8 * data, size_t size)
{
    using Bytes64 = Int8 __attribute__((ext_vector_type(64)));
    using Counters64 = UInt8 __attribute__((ext_vector_type(64)));
    using WideCounters64 = UInt16 __attribute__((ext_vector_type(64)));
    using Mask64 = bool __attribute__((ext_vector_type(64)));
    using Bytes16 = Int8 __attribute__((ext_vector_type(16)));
    using Counters16 = UInt8 __attribute__((ext_vector_type(16)));
    using Mask16 = bool __attribute__((ext_vector_type(16)));

    constexpr auto threshold = static_cast<Int8>(0xBF);
    /// `(byte ^ 0x80) & 0xC0` is nonzero exactly where `byte > threshold` is true: a comparison would
    /// depend on `-faltivec-src-compat` on PowerPC.
    constexpr auto flip = static_cast<Int8>(0x80);
    constexpr auto top_two_bits = static_cast<Int8>(0xC0);

    size_t res = 0;
    const UInt8 * end = data + size;

    /// One counter per byte of a 64-byte block: `vpcmpgtb` plus `vpsubb` on x86, `cmgt` plus `sub` on NEON.
    /// A counter is one byte, so the counters are summed every 255 blocks, and 64 * 255 fits in `UInt16`.
    while (end - data >= 64)
    {
        const size_t blocks = std::min<size_t>(255, (end - data) / 64);
        Counters64 counters = {};
        for (size_t i = 0; i < blocks; ++i, data += 64)
        {
            Bytes64 bytes;
            memcpy(&bytes, data, sizeof(bytes));
            counters += __builtin_convertvector(__builtin_convertvector((bytes ^ flip) & top_two_bits, Mask64), Counters64);
        }
        res += __builtin_reduce_add(__builtin_convertvector(counters, WideCounters64));
    }

    for (; end - data >= 16; data += 16)
    {
        Bytes16 bytes;
        memcpy(&bytes, data, sizeof(bytes));
        res += __builtin_reduce_add(__builtin_convertvector(__builtin_convertvector((bytes ^ flip) & top_two_bits, Mask16), Counters16));
    }

    for (; data < end; ++data)
        res += static_cast<Int8>(*data) > threshold;

    return res;
}


size_t convertCodePointToUTF8(int code_point, char * out_bytes, size_t out_length);
std::optional<uint32_t> convertUTF8ToCodePoint(const char * in_bytes, size_t in_length);

/// Surrogate code points are reserved for UTF-16 and are not Unicode scalar values,
/// so they have no valid UTF-8 encoding. `convertCodePointToUTF8` doesn't check that,
/// it encodes them as CESU-8, so callers must reject them beforehand.
constexpr bool isSurrogateCodePoint(UInt32 code_point)
{
    return code_point >= 0xD800 && code_point <= 0xDFFF;
}

/// A prefix of at most `max_size` bytes that does not split a UTF-8 character. Not greater than `value`.
std::string_view truncateStringLowerBound(std::string_view value, size_t max_size);

/// A string of about `max_size` bytes greater than `value` and every string with the same prefix:
/// the last character of the truncated prefix is incremented. `std::nullopt` if there is no such string.
std::optional<std::string> truncateStringUpperBound(std::string_view value, size_t max_size);


/// An SGR ("Select Graphic Rendition") sequence: `ESC [`, then any number of the bytes `0`-`9`, `;` and `:`, then `m`.
/// It only sets the colors and the style of the text after it. A longer one than this does not count.
inline constexpr size_t max_sgr_sequence_size = 256;

enum class SGRSequence
{
    None,
    Incomplete,
    Complete,
};

/// Whether `data` starts with an SGR sequence (`Complete`, its size in `sequence_size`), does not (`None`), or ends
/// before it can tell and is shorter than `max_sgr_sequence_size` (`Incomplete`).
SGRSequence matchSGRSequence(const UInt8 * data, size_t size, size_t & sequence_size) noexcept;

/// returns UTF-8 wcswidth. Invalid sequence is treated as zero width character.
/// A complete SGR sequence has zero width; any other `ESC` is a control of zero width, and the bytes after it are text.
/// `prefix` is used to compute the `\t` width which extends the string before
/// and include `\t` to the nearest longer length with multiple of eight.
size_t computeWidth(const UInt8 * data, size_t size, size_t prefix = 0) noexcept;

/// The number of terminal columns that one code point takes, as `computeWidth` counts it:
/// zero for a combining or a non-printable one, two for a wide one (CJK, most emoji).
size_t codePointWidth(UInt32 code_point) noexcept;


/** Calculate the maximum number of bytes, so that substring of this size fits in 'limit' width.
  *
  * For example, we have string "x你好", it has 3 code points and visible width of 5 and byte size of 7.

  * Suppose we have limit = 3.
  * Then we have to return 4 as maximum number of bytes
  *  and the truncated string will be "x你": two code points, visible width 3, byte size 4.
  *
  * The same result will be for limit 4, because the last character would not fit.
  */
size_t computeBytesBeforeWidth(const UInt8 * data, size_t size, size_t prefix, size_t limit) noexcept;

/** Calculate the number of bytes before limit-th code point.
  */
size_t computeBytesBeforeCodePoint(const UInt8 * data, size_t size, size_t limit) noexcept;

/// True if `utf8CaseFold` maps a non-ASCII code point onto `c` or its other case, so a byte compare misses the match.
/// Defined in StringSearcher.cpp, which the wasm parser does not build. Today no character qualifies.
bool isASCIIReachableByCaseFolding(char c);

}

}
