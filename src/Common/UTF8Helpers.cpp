#include <Common/UTF8Helpers.h>
#include <Common/StringUtils.h>
#include <Poco/UTF8Encoding.h>

#include <widechar_width.h>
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

/// The terminal columns of a `widechar_wcwidth` result, as in terminals with Unicode 9 or newer widths: most emoji take two.
size_t terminalWidth(int width)
{
    switch (width)
    {
        case widechar_nonprint:
        case widechar_combining:
        case widechar_unassigned:
        case widechar_non_character:
            return 0;
        case widechar_ambiguous:
        case widechar_private_use:
            return 1;
        case widechar_widened_in_9:
            return 2;
        default:
            return static_cast<size_t>(width);
    }
}

/// The width of a code point and the interval of code points around it that have the same width,
/// so that the next code point of the same script usually needs no binary search over the tables.
struct CodePointWidthCache
{
    UInt32 lo = 1;
    UInt32 hi = 0;
    size_t width = 0;

    size_t get(UInt32 code_point)
    {
        if (code_point < lo || code_point > hi)
            lookUp(code_point);
        return width;
    }

    /// Whether the code point of the last `get` is a combining one: a mark or a variation selector.
    [[nodiscard]] bool combining() const { return is_combining; }

private:
    bool is_combining = false;

    /// Like `widechar_in_table`, and narrows the interval to the range or the gap around `code_point`.
    template <typename Table>
    bool inTable(const Table & table, UInt32 code_point)
    {
        const auto * where = std::lower_bound(std::begin(table), std::end(table), code_point,
            [](widechar_range range, UInt32 value) { return range.hi < value; });
        if (where != std::end(table) && where->lo <= code_point)
        {
            lo = std::max(lo, where->lo);
            hi = std::min(hi, where->hi);
            return true;
        }
        if (where != std::begin(table))
            lo = std::max(lo, std::prev(where)->hi + 1);
        if (where != std::end(table))
            hi = std::min(hi, where->lo - 1);
        return false;
    }

    /// The same checks in the same order as `widechar_wcwidth`: every code point of the interval
    /// is in the same table and in none of the tables checked before it.
    void lookUp(UInt32 code_point)
    {
        lo = 0;
        hi = 0x10FFFF;
        int res = 1;
        if (inTable(widechar_ascii_table, code_point))
            res = 1;
        else if (inTable(widechar_private_table, code_point))
            res = widechar_private_use;
        else if (inTable(widechar_nonprint_table, code_point))
            res = widechar_nonprint;
        else if (inTable(widechar_nonchar_table, code_point))
            res = widechar_non_character;
        else if (inTable(widechar_combining_table, code_point) || inTable(widechar_combiningletters_table, code_point))
            res = widechar_combining;
        else if (inTable(widechar_doublewide_table, code_point))
            res = 2;
        else if (inTable(widechar_ambiguous_table, code_point))
            res = widechar_ambiguous;
        else if (inTable(widechar_unassigned_table, code_point))
            res = widechar_unassigned;
        else if (inTable(widechar_widened_table, code_point))
            res = widechar_widened_in_9;
        width = terminalWidth(res);
        is_combining = res == widechar_combining;
    }
};

/// The code points with the property `Extended_Pictographic`, from emoji-data.txt of Unicode 17.0.0 (as `widechar_width.h`).
constexpr widechar_range extended_pictographic_table[] = {
    {0x000A9, 0x000A9}, {0x000AE, 0x000AE}, {0x0203C, 0x0203C}, {0x02049, 0x02049},
    {0x02122, 0x02122}, {0x02139, 0x02139}, {0x02194, 0x02199}, {0x021A9, 0x021AA},
    {0x0231A, 0x0231B}, {0x02328, 0x02328}, {0x023CF, 0x023CF}, {0x023E9, 0x023F3},
    {0x023F8, 0x023FA}, {0x024C2, 0x024C2}, {0x025AA, 0x025AB}, {0x025B6, 0x025B6},
    {0x025C0, 0x025C0}, {0x025FB, 0x025FE}, {0x02600, 0x02604}, {0x0260E, 0x0260E},
    {0x02611, 0x02611}, {0x02614, 0x02615}, {0x02618, 0x02618}, {0x0261D, 0x0261D},
    {0x02620, 0x02620}, {0x02622, 0x02623}, {0x02626, 0x02626}, {0x0262A, 0x0262A},
    {0x0262E, 0x0262F}, {0x02638, 0x0263A}, {0x02640, 0x02640}, {0x02642, 0x02642},
    {0x02648, 0x02653}, {0x0265F, 0x02660}, {0x02663, 0x02663}, {0x02665, 0x02666},
    {0x02668, 0x02668}, {0x0267B, 0x0267B}, {0x0267E, 0x0267F}, {0x02692, 0x02697},
    {0x02699, 0x02699}, {0x0269B, 0x0269C}, {0x026A0, 0x026A1}, {0x026A7, 0x026A7},
    {0x026AA, 0x026AB}, {0x026B0, 0x026B1}, {0x026BD, 0x026BE}, {0x026C4, 0x026C5},
    {0x026C8, 0x026C8}, {0x026CE, 0x026CF}, {0x026D1, 0x026D1}, {0x026D3, 0x026D4},
    {0x026E9, 0x026EA}, {0x026F0, 0x026F5}, {0x026F7, 0x026FA}, {0x026FD, 0x026FD},
    {0x02702, 0x02702}, {0x02705, 0x02705}, {0x02708, 0x0270D}, {0x0270F, 0x0270F},
    {0x02712, 0x02712}, {0x02714, 0x02714}, {0x02716, 0x02716}, {0x0271D, 0x0271D},
    {0x02721, 0x02721}, {0x02728, 0x02728}, {0x02733, 0x02734}, {0x02744, 0x02744},
    {0x02747, 0x02747}, {0x0274C, 0x0274C}, {0x0274E, 0x0274E}, {0x02753, 0x02755},
    {0x02757, 0x02757}, {0x02763, 0x02764}, {0x02795, 0x02797}, {0x027A1, 0x027A1},
    {0x027B0, 0x027B0}, {0x027BF, 0x027BF}, {0x02934, 0x02935}, {0x02B05, 0x02B07},
    {0x02B1B, 0x02B1C}, {0x02B50, 0x02B50}, {0x02B55, 0x02B55}, {0x03030, 0x03030},
    {0x0303D, 0x0303D}, {0x03297, 0x03297}, {0x03299, 0x03299}, {0x1F004, 0x1F004},
    {0x1F02C, 0x1F02F}, {0x1F094, 0x1F09F}, {0x1F0AF, 0x1F0B0}, {0x1F0C0, 0x1F0C0},
    {0x1F0CF, 0x1F0D0}, {0x1F0F6, 0x1F0FF}, {0x1F170, 0x1F171}, {0x1F17E, 0x1F17F},
    {0x1F18E, 0x1F18E}, {0x1F191, 0x1F19A}, {0x1F1AE, 0x1F1E5}, {0x1F201, 0x1F20F},
    {0x1F21A, 0x1F21A}, {0x1F22F, 0x1F22F}, {0x1F232, 0x1F23A}, {0x1F23C, 0x1F23F},
    {0x1F249, 0x1F25F}, {0x1F266, 0x1F321}, {0x1F324, 0x1F393}, {0x1F396, 0x1F397},
    {0x1F399, 0x1F39B}, {0x1F39E, 0x1F3F0}, {0x1F3F3, 0x1F3F5}, {0x1F3F7, 0x1F3FA},
    {0x1F400, 0x1F4FD}, {0x1F4FF, 0x1F53D}, {0x1F549, 0x1F54E}, {0x1F550, 0x1F567},
    {0x1F56F, 0x1F570}, {0x1F573, 0x1F57A}, {0x1F587, 0x1F587}, {0x1F58A, 0x1F58D},
    {0x1F590, 0x1F590}, {0x1F595, 0x1F596}, {0x1F5A4, 0x1F5A5}, {0x1F5A8, 0x1F5A8},
    {0x1F5B1, 0x1F5B2}, {0x1F5BC, 0x1F5BC}, {0x1F5C2, 0x1F5C4}, {0x1F5D1, 0x1F5D3},
    {0x1F5DC, 0x1F5DE}, {0x1F5E1, 0x1F5E1}, {0x1F5E3, 0x1F5E3}, {0x1F5E8, 0x1F5E8},
    {0x1F5EF, 0x1F5EF}, {0x1F5F3, 0x1F5F3}, {0x1F5FA, 0x1F64F}, {0x1F680, 0x1F6C5},
    {0x1F6CB, 0x1F6D2}, {0x1F6D5, 0x1F6E5}, {0x1F6E9, 0x1F6E9}, {0x1F6EB, 0x1F6F0},
    {0x1F6F3, 0x1F6FF}, {0x1F7DA, 0x1F7FF}, {0x1F80C, 0x1F80F}, {0x1F848, 0x1F84F},
    {0x1F85A, 0x1F85F}, {0x1F888, 0x1F88F}, {0x1F8AE, 0x1F8AF}, {0x1F8BC, 0x1F8BF},
    {0x1F8C2, 0x1F8CF}, {0x1F8D9, 0x1F8FF}, {0x1F90C, 0x1F93A}, {0x1F93C, 0x1F945},
    {0x1F947, 0x1F9FF}, {0x1FA58, 0x1FA5F}, {0x1FA6E, 0x1FAFF}, {0x1FC00, 0x1FFFD},
};

constexpr UInt32 zero_width_joiner = 0x200D;
constexpr UInt32 variation_selector_16 = 0xFE0F;
constexpr UInt32 first_regional_indicator = 0x1F1E6;

bool isExtendedPictographic(UInt32 code_point)
{
    return code_point >= 0xA9 && widechar_in_table(extended_pictographic_table, code_point);
}

bool isEmojiModifier(UInt32 code_point)
{
    return code_point >= 0x1F3FB && code_point <= 0x1F3FF;
}

bool isRegionalIndicator(UInt32 code_point)
{
    return code_point >= first_regional_indicator && code_point <= 0x1F1FF;
}

bool isTag(UInt32 code_point)
{
    return code_point >= 0xE0020 && code_point <= 0xE007F;
}

/// A code point that the variation selector 16 turns into an emoji: a pictograph, or a keycap base.
bool isEmojiPresentationBase(UInt32 code_point)
{
    return isExtendedPictographic(code_point) || code_point == '#' || code_point == '*' || (code_point >= '0' && code_point <= '9');
}

/// Groups code points into characters as a terminal draws them: emoji sequences, letters with combining marks, flags.
struct CharacterJoiner
{
    UInt32 first_code_point = 0;
    size_t character_width = 0;
    bool after_joiner = false;

    /// The columns that a code point of `width` adds to the current character, or `std::nullopt` if it starts a new one.
    ALWAYS_INLINE std::optional<size_t> join(UInt32 code_point, size_t width, bool combining)
    {
        /// Only a code point of zero width, a modifier or a regional indicator, or one after a joiner continues a character.
        if (width != 0 && !after_joiner && code_point < first_regional_indicator)
            return start(code_point, width);
        return joinSlow(code_point, width, combining);
    }

    /// Starts a new character with a code point that cannot continue the current one.
    std::nullopt_t start(UInt32 code_point, size_t width)
    {
        first_code_point = code_point;
        character_width = width;
        after_joiner = false;
        return std::nullopt;
    }

private:
    size_t widen(size_t width)
    {
        const size_t added = width > character_width ? width - character_width : 0;
        character_width += added;
        return added;
    }

    std::optional<size_t> joinSlow(UInt32 code_point, size_t width, bool combining)
    {
        const bool joined = std::exchange(after_joiner, false);
        if (character_width == 0)
            return start(code_point, width);

        if (code_point == zero_width_joiner)
        {
            after_joiner = true;
            return 0;
        }

        if (width == 0)
        {
            /// A control or a format character, e.g. ZERO WIDTH SPACE, is not a part of a character.
            if (!combining && !isTag(code_point))
                return start(code_point, 0);
            /// An emoji that is narrow as text is wide as an emoji.
            if (code_point == variation_selector_16 && character_width == 1 && isEmojiPresentationBase(first_code_point))
                return widen(2);
            return 0;
        }

        /// A regional indicator has the width 1, and a pair of them is a flag.
        if (isRegionalIndicator(code_point))
        {
            if (character_width == 1 && isRegionalIndicator(first_code_point))
                return widen(2);
            return start(code_point, width);
        }

        if ((isEmojiModifier(code_point) || (joined && isExtendedPictographic(code_point))) && isExtendedPictographic(first_code_point))
            return widen(width);
        return start(code_point, width);
    }
};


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
size_t computeWidthImpl(const UInt8 * data, size_t size, size_t prefix, size_t limit) noexcept
{
    UTF8Decoder decoder;
    CodePointWidthCache width_cache;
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
                joiner.start(data[i - 1], 1);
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
                        added = joiner.join(decoder.codepoint, 0, false);
                        i += sgr_size - 1;
                    }
                    else if (decoder.codepoint == '\t')
                    {
                        added = joiner.join(decoder.codepoint, 0, false);
                        next_width += 8 - (prefix + width) % 8;
                    }
                    else
                    {
                        const size_t code_point_width = width_cache.get(decoder.codepoint);
                        added = joiner.join(decoder.codepoint, code_point_width, width_cache.combining());
                        next_width += added ? *added : code_point_width;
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

size_t computeWidth(const UInt8 * data, size_t size, size_t prefix) noexcept
{
    return computeWidthImpl<Width>(data, size, prefix, 0);
}

size_t codePointWidth(UInt32 code_point) noexcept
{
    /// A text is usually in one script, so the code point is most often in the interval of the previous one.
    static thread_local CodePointWidthCache width_cache;
    return width_cache.get(code_point);
}

size_t computeBytesBeforeWidth(const UInt8 * data, size_t size, size_t prefix, size_t limit) noexcept
{
    return computeWidthImpl<BytesBeforeLimit>(data, size, prefix, limit);
}

size_t computeCharacterSize(const UInt8 * data, size_t size) noexcept
{
    return computeWidthImpl<CharacterSize>(data, size, 0, 0);
}

size_t computeBytesToWidth(const UInt8 * data, size_t size, size_t prefix, size_t limit) noexcept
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
