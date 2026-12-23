#include <Common/UTF8Helpers.h>
#include <Common/StringUtils.h>
#include <Poco/UTF8Encoding.h>

#include "config.h"

#if USE_ICU
#    include <Common/ICUBreakIterator.h>
#    include <unicode/uchar.h>
#    include <unicode/utf8.h>
#endif

#include <algorithm>
#include <bit>
#include <cstring>
#include <optional>
#include <type_traits>
#include <utility>

namespace DB
{

namespace UTF8
{

// based on https://bjoern.hoehrmann.de/utf-8/decoder/dfa/
// Copyright (c) 2008-2009 Bjoern Hoehrmann <bjoern@hoehrmann.de>
// Permission is hereby granted, free of charge, to any person obtaining a copy
// of this software and associated documentation files (the "Software"), to deal
// in the Software without restriction, including without limitation the rights
// to use, copy, modify, merge, publish, distribute, sublicense, and/or sell
// copies of the Software, and to permit persons to whom the Software is
// furnished to do so, subject to the following conditions: The above copyright
// notice and this permission notice shall be included in all copies or
// substantial portions of the Software.
// THE SOFTWARE IS PROVIDED "AS IS", WITHOUT WARRANTY OF ANY KIND, EXPRESS OR
// IMPLIED, INCLUDING BUT NOT LIMITED TO THE WARRANTIES OF MERCHANTABILITY,
// FITNESS FOR A PARTICULAR PURPOSE AND NONINFRINGEMENT. IN NO EVENT SHALL THE
// AUTHORS OR COPYRIGHT HOLDERS BE LIABLE FOR ANY CLAIM, DAMAGES OR OTHER
// LIABILITY, WHETHER IN AN ACTION OF CONTRACT, TORT OR OTHERWISE, ARISING FROM,
// OUT OF OR IN CONNECTION WITH THE SOFTWARE OR THE USE OR OTHER DEALINGS IN THE
// SOFTWARE.

static const UInt8 TABLE[] =
{
    0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0, // 00..1f
    0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0, // 20..3f
    0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0, // 40..5f
    0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0,0, // 60..7f
    1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,9,9,9,9,9,9,9,9,9,9,9,9,9,9,9,9, // 80..9f
    7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7,7, // a0..bf
    8,8,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2,2, // c0..df
    0xa,0x3,0x3,0x3,0x3,0x3,0x3,0x3,0x3,0x3,0x3,0x3,0x3,0x4,0x3,0x3, // e0..ef
    0xb,0x6,0x6,0x6,0x5,0x8,0x8,0x8,0x8,0x8,0x8,0x8,0x8,0x8,0x8,0x8, // f0..ff
    0x0,0x1,0x2,0x3,0x5,0x8,0x7,0x1,0x1,0x1,0x4,0x6,0x1,0x1,0x1,0x1, // s0..s0
    1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,1,0,1,1,1,1,1,0,1,0,1,1,1,1,1,1, // s1..s2
    1,2,1,1,1,1,1,2,1,2,1,1,1,1,1,1,1,1,1,1,1,1,1,2,1,1,1,1,1,1,1,1, // s3..s4
    1,2,1,1,1,1,1,1,1,2,1,1,1,1,1,1,1,1,1,1,1,1,1,3,1,3,1,1,1,1,1,1, // s5..s6
    1,3,1,1,1,1,1,3,1,3,1,1,1,1,1,1,1,3,1,1,1,1,1,1,1,1,1,1,1,1,1,1, // s7..s8
};

struct UTF8Decoder
{
    enum
    {
        ACCEPT = 0,
        REJECT = 1
    };

    UInt32 decode(UInt8 byte)
    {
        UInt32 type = TABLE[byte];
        codepoint = (state != ACCEPT) ? (byte & 0x3fu) | (codepoint << 6) : (0xff >> type) & byte;
        state = TABLE[256 + state * 16 + type];
        return state;
    }

    void reset()
    {
        state = ACCEPT;
        codepoint = 0xfffdU;
    }

    UInt8 state {ACCEPT};
    UInt32 codepoint {0};
};

namespace
{

constexpr UInt32 variation_selector_16 = 0xFE0F;

/// A code point that the variation selector 16 makes a keycap emoji.
bool isKeycapBase(UInt32 code_point)
{
    return code_point == '#' || code_point == '*' || (code_point >= '0' && code_point <= '9');
}

#if USE_ICU

/// The columns of a code point as `widechar_wcwidth` of https://github.com/ridiculousfish/widecharwidth counts them with
/// Unicode 9 widths (most emoji take two columns), except that a regional indicator takes one, as a half of a flag.
size_t widthOfCodePoint(UInt32 code_point)
{
    const auto category = u_charType(code_point);
    if (category == U_PRIVATE_USE_CHAR)
        return 1;
    if (category == U_CONTROL_CHAR || category == U_FORMAT_CHAR || category == U_LINE_SEPARATOR || category == U_PARAGRAPH_SEPARATOR
        || category == U_SURROGATE || category == U_NON_SPACING_MARK || category == U_ENCLOSING_MARK
        || category == U_COMBINING_SPACING_MARK || u_hasBinaryProperty(code_point, UCHAR_NONCHARACTER_CODE_POINT))
        return 0;
    const auto hangul = u_getIntPropertyValue(code_point, UCHAR_HANGUL_SYLLABLE_TYPE);
    if (hangul == U_HST_VOWEL_JAMO || hangul == U_HST_TRAILING_JAMO)
        return 0;
    const auto east_asian_width = u_getIntPropertyValue(code_point, UCHAR_EAST_ASIAN_WIDTH);
    if (east_asian_width == U_EA_WIDE || east_asian_width == U_EA_FULLWIDTH)
        return 2;
    if (category == U_UNASSIGNED)
        return 0;
    if (u_hasBinaryProperty(code_point, UCHAR_EMOJI_PRESENTATION) && !u_hasBinaryProperty(code_point, UCHAR_REGIONAL_INDICATOR))
        return 2;
    return 1;
}

bool isPrivateUse(UInt32 code_point)
{
    return u_charType(code_point) == U_PRIVATE_USE_CHAR;
}

bool isPictographic(UInt32 code_point)
{
    return u_hasBinaryProperty(code_point, UCHAR_EXTENDED_PICTOGRAPHIC);
}

bool isRegionalIndicator(UInt32 code_point)
{
    return u_hasBinaryProperty(code_point, UCHAR_REGIONAL_INDICATOR);
}

size_t widthOfCharacter(const UInt8 * begin, const UInt8 * end);

/// The characters (extended grapheme clusters of UAX #29) of a text.
class CharacterBreaks
{
public:
    CharacterBreaks(const UInt8 * data_, size_t size_) : data(data_), size(size_) {}

    /// The end of the character that starts at `pos`, and its columns.
    size_t next(size_t pos, size_t & width)
    {
        /// Most text is of code points that join no other, so a character ends without ICU. The code point after it is
        /// kept for the next call.
        const CodePoint current = pos == lookahead.begin ? lookahead : decode(pos);
        if (current.break_property == U_GCB_OTHER)
        {
            lookahead = current.end < size ? decode(current.end) : CodePoint{};
            const auto next_property = lookahead.break_property;
            if (current.end == size || next_property == U_GCB_OTHER || next_property == U_GCB_CONTROL
                || next_property == U_GCB_CR || next_property == U_GCB_LF)
            {
                width = widthOfCodePoint(current.code_point);
                return current.end;
            }
        }

        if (!iterator)
        {
            iterator = &ICUBreakIterator::get(UBRK_CHARACTER, "");
            iterator->setText(reinterpret_cast<const char *>(data), size);
        }
        const size_t end = iterator->following(pos);
        width = widthOfCharacter(data + pos, data + end);
        return end;
    }

private:
    struct CodePoint
    {
        size_t begin = std::numeric_limits<size_t>::max();
        size_t end = 0;
        UChar32 code_point = -1;
        int32_t break_property = -1;
    };

    CodePoint decode(size_t pos) const
    {
        CodePoint result{.begin = pos};
        int32_t length = 0;
        U8_NEXT(data + pos, length, static_cast<int32_t>(std::min<size_t>(size - pos, 4)), result.code_point);
        result.end = pos + length;
        if (result.code_point >= 0)
            result.break_property = u_getIntPropertyValue(result.code_point, UCHAR_GRAPHEME_CLUSTER_BREAK);
        return result;
    }

    const UInt8 * data;
    size_t size;
    CodePoint lookahead;
    ICUBreakIterator * iterator = nullptr;
};

#else

/// Without ICU, every code point but a control takes one column and is a character of its own.
size_t widthOfCodePoint(UInt32 code_point)
{
    return code_point < 0x20 || (code_point >= 0x7F && code_point < 0xA0) ? 0 : 1;
}

bool isPrivateUse(UInt32) { return false; }
bool isPictographic(UInt32) { return false; }
bool isRegionalIndicator(UInt32) { return false; }

size_t widthOfCharacter(const UInt8 * begin, const UInt8 * end);

class CharacterBreaks
{
public:
    CharacterBreaks(const UInt8 * data_, size_t size_) : data(data_), size(size_) {}

    size_t next(size_t pos, size_t & width) const
    {
        size_t end = pos + 1;
        while (end < size && isContinuationOctet(data[end]))
            ++end;
        width = widthOfCharacter(data + pos, data + end);
        return end;
    }

private:
    const UInt8 * data;
    size_t size;
};

#endif

/// The columns of a character. An emoji, a sequence that starts with a pictograph or a regional indicator, is as wide as
/// its widest code point; other text, e.g. a letter with marks or a conjunct, takes the columns of its code points. The
/// variation selector 16 after a pictograph or a keycap base and a pair of regional indicators (a flag) take two columns.
/// Invalid UTF-8 takes no columns.
size_t widthOfCharacter(const UInt8 * begin, const UInt8 * end)
{
    UTF8Decoder decoder;
    size_t width = 0;
    size_t regional_indicators = 0;
    bool first = true;
    bool emoji = false;
    bool emoji_base = false;
    bool wide_emoji = false;
    for (const UInt8 * pos = begin; pos < end; ++pos)
    {
        const auto state = decoder.decode(*pos);
        if (state == UTF8Decoder::REJECT)
            decoder.reset();
        if (state != UTF8Decoder::ACCEPT)
            continue;
        const UInt32 code_point = decoder.codepoint;
        if (first)
        {
            emoji = isPictographic(code_point) || isRegionalIndicator(code_point);
            emoji_base = emoji || isKeycapBase(code_point);
            first = false;
        }
        regional_indicators += isRegionalIndicator(code_point);
        wide_emoji |= (code_point == variation_selector_16 && emoji_base) || regional_indicators == 2;
        const size_t code_point_width = widthOfCodePoint(code_point);
        width = emoji ? std::max(width, code_point_width) : width + code_point_width;
    }
    return wide_emoji ? std::max<size_t>(width, 2) : width;
}

enum ComputeWidthMode
{
    Width,              /// Calculate and return visible width
    BytesBeforeLimit,   /// Calculate and return the maximum number of bytes when substring fits in visible width.
    CharacterSize,      /// Calculate and return the number of bytes of the first character.
};

/// One bit per byte of a block of `block_size` bytes that is not printable ASCII (32 to 126), lowest bit first.
template <size_t block_size>
ALWAYS_INLINE UInt32 nonPrintableASCIIMask(const UInt8 * data)
{
    using Bytes = UInt8VectorType<block_size>;

    Bytes bytes;
    SIMD::load(bytes, data);
    /// A byte is printable iff `bytes - 32` is in [0, 94] (unsigned lanes, so the wraparound is well defined).
    /// The high bit of `x` is set for x >= 128 and that of `x + 33` for x in [95, 127], so the union is x > 94.
    const Bytes x = bytes - static_cast<UInt8>(32);
    return SIMD::bitMask<block_size>(SIMD::highBit(Bytes(x | (x + static_cast<UInt8>(33)))));
}

template <ComputeWidthMode mode>
size_t computeWidthImpl(const UInt8 * data, size_t size, size_t prefix, size_t limit)
{
    CharacterBreaks breaks(data, size);
    size_t width = 0;
    size_t i = 0;
    while (i < size)
    {
        /// Quickly skip regular ASCII
        if constexpr (mode != CharacterSize)
        {
            if (isPrintableASCII(data[i]))
            {
                const size_t run_begin = i;
                if constexpr (std::endian::native == std::endian::little)
                {
                    /// Advance by whole blocks until one has a byte to stop at, so that the next load does not
                    /// wait for the position of that byte.
                    UInt32 non_printable = 0;
                    for (; i + 32 <= size; i += 32)
                        if ((non_printable = nonPrintableASCIIMask<32>(&data[i])))
                            break;

                    if (!non_printable && i + 16 <= size)
                    {
                        non_printable = nonPrintableASCIIMask<16>(&data[i]);
                        if (!non_printable)
                            i += 16;
                    }

                    if (non_printable)
                        i += std::countr_zero(non_printable);
                }

                while (i < size && isPrintableASCII(data[i]))
                    ++i;

                /// The last ASCII character can start a character with the code points after it, e.g. combining marks.
                if (i < size && !isASCII(data[i]))
                    --i;
                width += i - run_begin;

                if (mode == BytesBeforeLimit && width > limit)
                    return i - (width - limit);
                if (i == size)
                    break;
            }
        }

        size_t character_end = i + 1;
        size_t character_width = 0;
        size_t sgr_size = 0;
        if (data[i] == '\x1b' && matchSGRSequence(data + i, size - i, sgr_size) == SGRSequence::Complete)
            character_end = i + sgr_size;
        else if (data[i] == '\t')
            character_width = 8 - (prefix + width) % 8;
        else
            character_end = breaks.next(i, character_width);

        if constexpr (mode == BytesBeforeLimit)
            if (width + character_width > limit)
                return i;
        if constexpr (mode == CharacterSize)
            return character_end;
        width += character_width;
        i = character_end;
    }

    return (mode == Width) ? width : size;
}

}

SGRSequence matchSGRSequence(const UInt8 * data, size_t size, size_t & sequence_size) noexcept
{
    if (size == 0 || data[0] != '\x1b')
        return SGRSequence::None;
    if (size == 1)
        return SGRSequence::Incomplete;
    if (data[1] != '[')
        return SGRSequence::None;

    const size_t checked_size = std::min(size, max_sgr_sequence_size);
    for (size_t i = 2; i < checked_size; ++i)
    {
        if (data[i] == 'm')
        {
            sequence_size = i + 1;
            return SGRSequence::Complete;
        }
        if (!isNumericASCII(data[i]) && data[i] != ';' && data[i] != ':')
            return SGRSequence::None;
    }
    return size < max_sgr_sequence_size ? SGRSequence::Incomplete : SGRSequence::None;
}

size_t computeWidth(const UInt8 * data, size_t size, size_t prefix)
{
    return computeWidthImpl<Width>(data, size, prefix, 0);
}

size_t codePointWidth(UInt32 code_point)
{
    return widthOfCodePoint(code_point);
}

bool isVisibleCodePoint(UInt32 code_point)
{
    return widthOfCodePoint(code_point) != 0 && !isPrivateUse(code_point);
}

size_t computeBytesBeforeWidth(const UInt8 * data, size_t size, size_t prefix, size_t limit)
{
    return computeWidthImpl<BytesBeforeLimit>(data, size, prefix, limit);
}

size_t computeCharacterSize(const UInt8 * data, size_t size)
{
    return computeWidthImpl<CharacterSize>(data, size, 0, 0);
}

size_t computeBytesToWidth(const UInt8 * data, size_t size, size_t prefix, size_t limit)
{
    size_t bytes = computeBytesBeforeWidth(data, size, prefix, limit);
    if (bytes < size && computeWidth(data, bytes, prefix) < limit)
        bytes += computeCharacterSize(data + bytes, size - bytes);
    return bytes;
}


size_t computeBytesBeforeCodePoint(const UInt8 * data, size_t size, size_t limit) noexcept
{
    size_t code_point = 0;
    size_t bytes = 0;

    while (bytes < size && code_point < limit)
    {
        bytes += seqLength(data[bytes]);
        ++code_point;
    }

    return std::min(bytes, size);
}


size_t convertCodePointToUTF8(int code_point, char * out_bytes, size_t out_length)
{
    static const Poco::UTF8Encoding utf8;
    int res = utf8.convert(
        code_point,
        reinterpret_cast<uint8_t *>(out_bytes),
        static_cast<int>(out_length));
    chassert(res >= 0);
    return res;
}

std::optional<uint32_t> convertUTF8ToCodePoint(const char * in_bytes, size_t in_length)
{
    static const Poco::UTF8Encoding utf8;
    int res = utf8.queryConvert(
        reinterpret_cast<const uint8_t *>(in_bytes),
        static_cast<int>(in_length));

    if (res >= 0)
        return res;
    return {};
}

namespace
{

struct UTF8Character
{
    size_t start;
    UInt32 code_point;
};

/// The last character of the string, if it is a valid UTF-8 sequence.
std::optional<UTF8Character> lastUTF8Character(const std::string & s)
{
    const auto * begin = reinterpret_cast<const UInt8 *>(s.data());
    const UInt8 * last = begin + s.size() - 1;
    UTF8::syncBackward(last, begin);
    const size_t start = last - begin;
    const size_t length = s.size() - start;
    if (UTF8::seqLength(*last) != length)
        return std::nullopt;
    /// Rejects the overlong encodings, which do not keep the order of the code points.
    auto code_point = UTF8::convertUTF8ToCodePoint(s.data() + start, length);
    if (!code_point)
        return std::nullopt;
    return UTF8Character{start, *code_point};
}

}

std::string_view truncateStringLowerBound(std::string_view value, size_t max_size)
{
    if (value.size() <= max_size)
        return value;
    size_t length = max_size;
    /// The first byte after the prefix must not continue a character, which takes at most 4 bytes.
    for (size_t i = 0; i < 3 && length > 0 && UTF8::isContinuationOctet(static_cast<UInt8>(value[length])); ++i)
        --length;
    return value.substr(0, length);
}

std::optional<std::string> truncateStringUpperBound(std::string_view value, size_t max_size)
{
    std::string result(truncateStringLowerBound(value, max_size));
    /// Any string greater than the prefix and not starting with it is greater than all strings that start with it.
    while (!result.empty())
    {
        if (auto last = lastUTF8Character(result))
        {
            /// Increment the last character, which keeps valid UTF-8 valid for the readers that decode the bounds.
            result.resize(last->start);
            /// The largest code point cannot be incremented. U+FFFF is incremented to U+10000, which the readers
            /// comparing UTF-16 (Java) order before it. Increment the previous character instead.
            if (last->code_point >= 0x10FFFF || last->code_point == 0xFFFF)
                continue;
            UInt32 next = last->code_point + 1;
            if (UTF8::isSurrogateCodePoint(next))
                next = 0xE000;
            char encoded[4];
            const size_t encoded_size = UTF8::convertCodePointToUTF8(static_cast<int>(next), encoded, sizeof(encoded));
            result.append(encoded, encoded_size);
            return result;
        }
        /// Not valid UTF-8: increment the last byte.
        if (static_cast<UInt8>(result.back()) != 0xFF)
        {
            result.back() = static_cast<char>(static_cast<UInt8>(result.back()) + 1);
            return result;
        }
        result.pop_back();
    }
    return std::nullopt;
}

}
}
