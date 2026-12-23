#include <Common/UTF8Helpers.h>
#include <Common/Exception.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/StringUtils.h>
#include <Poco/UTF8Encoding.h>

#include "config.h"

#if USE_ICU
#    include <unicode/uchar.h>
#    include <unicode/ucptrie.h>
#    include <unicode/umutablecptrie.h>
#    include <unicode/uset.h>
#    include <Common/VectorWithMemoryTracking.h>
#endif

#include <algorithm>
#include <bit>
#include <cstring>
#include <optional>
#include <type_traits>
#include <utility>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int LOGICAL_ERROR;
}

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

/// The properties of a code point that decide how a terminal draws it, packed into one byte.
struct CodePointProperties
{
    static constexpr UInt8 WIDTH = 3;               /// The columns: 0, 1 or 2.
    static constexpr UInt8 EXTENDS = 4;             /// Continues the character before it: a mark, a variation selector, a tag.
    static constexpr UInt8 PICTOGRAPHIC = 8;        /// `Extended_Pictographic`.
    static constexpr UInt8 REGIONAL_INDICATOR = 16; /// A half of a flag.
    static constexpr UInt8 PRIVATE_USE = 32;
    static constexpr UInt8 GRAPHEME_EXTEND = 64;    /// `Grapheme_Cluster_Break=Extend`, e.g. an emoji modifier (a skin tone).
    static constexpr UInt8 EMOJI_MODIFIER_BASE = 128; /// A pictograph that an emoji modifier right after it continues.

    UInt8 bits = 0;

    size_t width() const { return bits & WIDTH; }
    bool has(UInt8 flag) const { return bits & flag; }
};

#if USE_ICU

/// The width as `widechar_wcwidth` of https://github.com/ridiculousfish/widecharwidth counts it with Unicode 9 widths
/// (most emoji take two columns), except that a regional indicator takes one, as a half of a flag.
UInt8 computeProperties(UChar32 code_point)
{
    UInt8 bits = 0;
    const auto category = u_charType(code_point);
    const auto east_asian_width = u_getIntPropertyValue(code_point, UCHAR_EAST_ASIAN_WIDTH);
    const auto hangul = u_getIntPropertyValue(code_point, UCHAR_HANGUL_SYLLABLE_TYPE);
    if (category == U_PRIVATE_USE_CHAR)
        bits = 1 | CodePointProperties::PRIVATE_USE;
    else if (category == U_CONTROL_CHAR || category == U_FORMAT_CHAR || category == U_LINE_SEPARATOR
        || category == U_PARAGRAPH_SEPARATOR || category == U_SURROGATE || u_hasBinaryProperty(code_point, UCHAR_NONCHARACTER_CODE_POINT))
        bits = 0;
    else if (category == U_NON_SPACING_MARK || category == U_ENCLOSING_MARK || category == U_COMBINING_SPACING_MARK
        || hangul == U_HST_VOWEL_JAMO || hangul == U_HST_TRAILING_JAMO)
        bits = CodePointProperties::EXTENDS;
    else if (east_asian_width == U_EA_WIDE || east_asian_width == U_EA_FULLWIDTH)
        bits = 2;
    else if (category == U_UNASSIGNED)
        bits = 0;
    else if (u_hasBinaryProperty(code_point, UCHAR_EMOJI_PRESENTATION) && !u_hasBinaryProperty(code_point, UCHAR_REGIONAL_INDICATOR))
        bits = 2;
    else
        bits = 1;

    if (code_point >= 0xE0020 && code_point <= 0xE007F)
        bits |= CodePointProperties::EXTENDS;
    if (u_getIntPropertyValue(code_point, UCHAR_GRAPHEME_CLUSTER_BREAK) == U_GCB_EXTEND)
        bits |= CodePointProperties::GRAPHEME_EXTEND;
    if (u_hasBinaryProperty(code_point, UCHAR_EMOJI_MODIFIER_BASE))
        bits |= CodePointProperties::EMOJI_MODIFIER_BASE;
    if (u_hasBinaryProperty(code_point, UCHAR_EXTENDED_PICTOGRAPHIC))
        bits |= CodePointProperties::PICTOGRAPHIC;
    if (u_hasBinaryProperty(code_point, UCHAR_REGIONAL_INDICATOR))
        bits |= CodePointProperties::REGIONAL_INDICATOR;
    return bits;
}

/// The properties that `computeProperties` reads, and the code points where it checks a range of its own (the tags).
constexpr UProperty enumerated_properties[]
    = {UCHAR_GENERAL_CATEGORY, UCHAR_EAST_ASIAN_WIDTH, UCHAR_HANGUL_SYLLABLE_TYPE, UCHAR_GRAPHEME_CLUSTER_BREAK};
constexpr UProperty binary_properties[] = {UCHAR_NONCHARACTER_CODE_POINT, UCHAR_EMOJI_PRESENTATION, UCHAR_REGIONAL_INDICATOR,
    UCHAR_EMOJI_MODIFIER_BASE, UCHAR_EXTENDED_PICTOGRAPHIC};
constexpr UChar32 own_boundaries[] = {0xE0020, 0xE0080};

/// `computeProperties` of every code point, about 17 KiB. It is computed once per range of code points where all the
/// properties that it reads are the same.
const UCPTrie * buildPropertiesTrie()
{
    UErrorCode status = U_ZERO_ERROR;
    VectorWithMemoryTracking<UChar32> boundaries(std::begin(own_boundaries), std::end(own_boundaries));
    boundaries.push_back(0);
    for (const UProperty property : enumerated_properties)
    {
        const UCPMap * map = u_getIntPropertyMap(property, &status);
        for (UChar32 start = 0; U_SUCCESS(status) && start <= UCHAR_MAX_VALUE;)
        {
            start = ucpmap_getRange(map, start, UCPMAP_RANGE_NORMAL, 0, nullptr, nullptr, nullptr) + 1;
            boundaries.push_back(start);
        }
    }
    for (const UProperty property : binary_properties)
    {
        const USet * set = u_getBinaryPropertySet(property, &status);
        for (int32_t i = 0; U_SUCCESS(status) && i < uset_getRangeCount(set); ++i)
        {
            UChar32 first = 0;
            UChar32 last = 0;
            uset_getItem(set, i, &first, &last, nullptr, 0, &status);
            boundaries.push_back(first);
            boundaries.push_back(last + 1);
        }
    }
    std::ranges::sort(boundaries);
    boundaries.erase(std::unique(boundaries.begin(), boundaries.end()), boundaries.end());

    UMutableCPTrie * builder = umutablecptrie_open(0, 0, &status);
    for (size_t i = 0; U_SUCCESS(status) && i + 1 < boundaries.size(); ++i)
        umutablecptrie_setRange(builder, boundaries[i], boundaries[i + 1] - 1, computeProperties(boundaries[i]), &status);
    const UCPTrie * trie = umutablecptrie_buildImmutable(builder, UCPTRIE_TYPE_FAST, UCPTRIE_VALUE_BITS_8, &status);
    umutablecptrie_close(builder);
    if (U_FAILURE(status))
        throw Exception(
            status == U_MEMORY_ALLOCATION_ERROR ? ErrorCodes::CANNOT_ALLOCATE_MEMORY : ErrorCodes::LOGICAL_ERROR,
            "Cannot build the table of the widths of code points: {}", u_errorName(status));
    return trie;
}

CodePointProperties getProperties(UInt32 code_point)
{
    static const UCPTrie * const trie = []
    {
        /// Lives as long as the process, not the query that first needs it.
        ServerOwnedMemoryScope not_charged_to_the_query;
        return buildPropertiesTrie();
    }();
    return {UCPTRIE_FAST_GET(trie, UCPTRIE_8, static_cast<UChar32>(code_point))};
}

#else

/// Without ICU, every code point but a control takes one column and is a character of its own.
CodePointProperties getProperties(UInt32 code_point)
{
    return {static_cast<UInt8>(code_point < 0x20 || (code_point >= 0x7F && code_point < 0xA0) ? 0 : 1)};
}

#endif

constexpr UInt32 zero_width_joiner = 0x200D;
constexpr UInt32 variation_selector_15 = 0xFE0E;
constexpr UInt32 variation_selector_16 = 0xFE0F;

/// A skin tone, which continues an emoji modifier base right before it.
bool isEmojiModifier(UInt32 code_point)
{
    return code_point >= 0x1F3FB && code_point <= 0x1F3FF;
}

/// A code point that the variation selector 16 turns into an emoji with a pictograph: a keycap base.
bool isKeycapBase(UInt32 code_point)
{
    return code_point == '#' || code_point == '*' || (code_point >= '0' && code_point <= '9');
}

/// Groups code points into characters as a terminal draws them: emoji sequences, letters with combining marks, flags.
struct CharacterJoiner
{
    size_t character_width = 0;
    /// The last code point is a pictograph or a keycap base, which the variation selector 16 right after it makes 2 wide.
    bool after_emoji_base = false;
    /// The last code point is an emoji modifier base, which an emoji modifier right after it continues.
    bool after_modifier_base = false;
    /// The last code point is a pictograph or extends one (UAX #29 GB11), so a joiner after it joins the next pictograph.
    bool after_pictograph = false;
    bool after_joiner = false;
    /// The character is one regional indicator, which pairs with a regional indicator right after it.
    bool lone_regional_indicator = false;

    /// The columns that a code point adds to the current character, or `std::nullopt` if it starts a new one.
    ALWAYS_INLINE std::optional<size_t> join(UInt32 code_point, CodePointProperties properties)
    {
        /// Only a code point of zero width, an `Extend` one or a regional indicator, or one after a joiner continues a character.
        if (properties.width() != 0 && !after_joiner
            && !properties.has(CodePointProperties::GRAPHEME_EXTEND | CodePointProperties::REGIONAL_INDICATOR))
            return start(code_point, properties);
        return joinSlow(code_point, properties);
    }

    /// Starts a new character with a code point that cannot continue the current one.
    std::nullopt_t start(UInt32 code_point, CodePointProperties properties)
    {
        character_width = properties.width();
        after_pictograph = properties.has(CodePointProperties::PICTOGRAPHIC);
        after_emoji_base = after_pictograph || isKeycapBase(code_point);
        after_modifier_base = properties.has(CodePointProperties::EMOJI_MODIFIER_BASE);
        after_joiner = false;
        lone_regional_indicator = properties.has(CodePointProperties::REGIONAL_INDICATOR);
        return std::nullopt;
    }

private:
    size_t widen(size_t width)
    {
        const size_t added = width > character_width ? width - character_width : 0;
        character_width += added;
        return added;
    }

    std::optional<size_t> joinSlow(UInt32 code_point, CodePointProperties properties)
    {
        const bool joined = std::exchange(after_joiner, false);
        const bool pairs = std::exchange(lone_regional_indicator, false);
        const bool after_base = std::exchange(after_emoji_base, false);
        const bool modifies = std::exchange(after_modifier_base, false);
        if (character_width == 0)
            return start(code_point, properties);

        if (code_point == zero_width_joiner)
        {
            after_joiner = std::exchange(after_pictograph, false);
            return 0;
        }

        if (properties.width() == 0)
        {
            /// A control or a format character, e.g. ZERO WIDTH SPACE, is not a part of a character.
            if (!properties.has(CodePointProperties::EXTENDS | CodePointProperties::GRAPHEME_EXTEND))
                return start(code_point, properties);
            if (!properties.has(CodePointProperties::GRAPHEME_EXTEND))
                after_pictograph = false;
            /// A text presentation selector ends an emoji sequence (UTS #51).
            if (code_point == variation_selector_15)
                after_pictograph = false;
            /// An emoji that is narrow as text is wide as an emoji, and an emoji modifier after it still applies (UTS #51).
            if (code_point == variation_selector_16 && after_base)
            {
                after_modifier_base = modifies;
                return widen(2);
            }
            return 0;
        }

        /// A regional indicator has the width 1, and a pair of them is a flag.
        if (properties.has(CodePointProperties::REGIONAL_INDICATOR))
        {
            if (pairs)
                return widen(2);
            return start(code_point, properties);
        }

        /// An emoji modifier continues an emoji modifier base right before it, another `Extend` code point continues a
        /// pictograph, and so does a pictograph after a joiner.
        const bool continues = isEmojiModifier(code_point)
            ? modifies
            : (after_pictograph && properties.has(CodePointProperties::GRAPHEME_EXTEND))
                || (joined && properties.has(CodePointProperties::PICTOGRAPHIC));
        if (continues)
        {
            after_pictograph = true;
            after_emoji_base = properties.has(CodePointProperties::PICTOGRAPHIC);
            after_modifier_base = properties.has(CodePointProperties::EMOJI_MODIFIER_BASE);
            return widen(properties.width());
        }
        return start(code_point, properties);
    }
};

/// Whether the text starts with a text presentation selector, after color changes.
bool startsWithTextPresentationSelector(const UInt8 * data, size_t size)
{
    size_t sgr_size = 0;
    while (size && data[0] == '\x1b' && matchSGRSequence(data, size, sgr_size) == SGRSequence::Complete)
    {
        data += sgr_size;
        size -= sgr_size;
    }
    return size >= 3 && data[0] == 0xEF && data[1] == 0xB8 && data[2] == 0x8E;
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
    UTF8Decoder decoder;
    CharacterJoiner joiner;
    size_t width = 0;
    size_t rollback = 0;
    size_t character_start = 0;
    for (size_t i = 0; i < size; ++i)
    {
        /// Quickly skip regular ASCII
        if constexpr (mode != CharacterSize)
        {
            /// At a byte that is not printable ASCII, e.g. every byte of a multi-byte character, the blocks
            /// cannot skip anything, and the mask is expensive to build on ARM, which has no `movemask`.
            if (isPrintableASCII(data[i]))
            {
                if constexpr (std::endian::native == std::endian::little)
                {
                    /// Advance by whole blocks until one has a byte to stop at, so that the next load does not
                    /// wait for the position of that byte.
                    UInt32 non_printable = 0;
                    for (; i + 32 <= size; i += 32, width += 32)
                        if ((non_printable = nonPrintableASCIIMask<32>(&data[i])))
                            break;

                    if (!non_printable && i + 16 <= size)
                    {
                        non_printable = nonPrintableASCIIMask<16>(&data[i]);
                        if (!non_printable)
                        {
                            i += 16;
                            width += 16;
                        }
                    }

                    if (non_printable)
                    {
                        const size_t printable = std::countr_zero(non_printable);
                        i += printable;
                        width += printable;
                    }
                }

                while (i < size && isPrintableASCII(data[i]))
                {
                    ++width;
                    ++i;
                }

                /// Printable ASCII never continues a character, so the last one is the current character.
                joiner.start(data[i - 1], CodePointProperties{1});
                character_start = i - 1;

                /// Now i points to position in bytes after regular ASCII sequence
                /// and if width > limit, then (width - limit) is the number of extra ASCII characters after width limit.

                if (mode == BytesBeforeLimit && width > limit)
                    return i - (width - limit);
            }
        }

        if (i < size)
        {
            switch (decoder.decode(data[i]))
            {
                case UTF8Decoder::REJECT:
                {
                    decoder.reset();
                    // invalid sequences seem to have zero width in modern terminals
                    // tested in libvte-based, alacritty, urxvt and xterm
                    i -= rollback;
                    rollback = 0;
                    break;
                }
                case UTF8Decoder::ACCEPT:
                {
                    // TODO: multiline support for '\n'

                    const size_t code_point_start = i - rollback;

                    // special treatment for '\t' and for an SGR sequence
                    size_t next_width = width;
                    size_t sgr_size = 0;
                    std::optional<size_t> added;
                    if (decoder.codepoint == '\x1b' && matchSGRSequence(data + i, size - i, sgr_size) == SGRSequence::Complete)
                    {
                        /// A color change does not end a character.
                        added = 0;
                        i += sgr_size - 1;
                    }
                    else if (decoder.codepoint == '\t')
                    {
                        added = joiner.join(decoder.codepoint, {});
                        next_width += 8 - (prefix + width) % 8;
                    }
                    else
                    {
                        auto properties = getProperties(decoder.codepoint);
                        /// A pictograph in text presentation is not a part of an emoji sequence (UTS #51).
                        if (startsWithTextPresentationSelector(data + i + 1, size - i - 1))
                            properties.bits &= ~CodePointProperties::PICTOGRAPHIC;
                        added = joiner.join(decoder.codepoint, properties);
                        next_width += added ? *added : properties.width();
                    }

                    if constexpr (mode == BytesBeforeLimit)
                        if (next_width > limit)
                            return added ? character_start : code_point_start;
                    if constexpr (mode == CharacterSize)
                        if (!added && code_point_start > 0)
                            return code_point_start;
                    if constexpr (mode != Width)
                        if (!added)
                            character_start = code_point_start;
                    width = next_width;

                    rollback = 0;
                    break;
                }
                // continue if we meet other values here
                default:
                    ++rollback;
            }
        }
    }

    // no need to handle trailing sequence as they have zero width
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
    return getProperties(code_point).width();
}

bool isVisibleCodePoint(UInt32 code_point)
{
    const auto properties = getProperties(code_point);
    return properties.width() != 0 && !properties.has(CodePointProperties::PRIVATE_USE);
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
