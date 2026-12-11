#include <Common/UTF8Helpers.h>
#include <Common/StringUtils.h>
#include <Poco/UTF8Encoding.h>

#include <widechar_width.h>
#include <algorithm>
#include <bit>
#include <cstring>
#include <type_traits>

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

private:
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
    }
};


enum ComputeWidthMode
{
    Width,              /// Calculate and return visible width
    BytesBeforeLimit    /// Calculate and return the maximum number of bytes when substring fits in visible width.
};

/// One bit per byte of a block of `block_size` bytes that is not printable ASCII (32 to 126), lowest bit first.
/// Turning the lanes into bits is endian dependent.
template <size_t block_size>
ALWAYS_INLINE UInt32 nonPrintableASCIIMask(const UInt8 * data)
{
    using Bytes = UInt8 __attribute__((ext_vector_type(block_size)));
    using Mask = bool __attribute__((ext_vector_type(block_size)));
    using Bits = std::conditional_t<block_size == 32, UInt32, UInt16>;
    static_assert(std::endian::native == std::endian::little);

    Bytes bytes;
    memcpy(&bytes, data, block_size);
    /// A byte is printable iff `bytes - 32` is in [0, 94] (unsigned lanes, so the wraparound is well defined).
    /// `x >> 7` is set for x >= 128 and `(x + 33) >> 7` for x in [95, 127], so the union is set exactly for x > 94.
    /// A comparison is not used because its result type would depend on `-faltivec-src-compat` on PowerPC.
    const Bytes x = bytes - static_cast<UInt8>(32);
    return __builtin_bit_cast(Bits, __builtin_convertvector((x | (x + static_cast<UInt8>(33))) >> 7, Mask));
}

template <ComputeWidthMode mode>
size_t computeWidthImpl(const UInt8 * data, size_t size, size_t prefix, size_t limit) noexcept
{
    UTF8Decoder decoder;
    CodePointWidthCache width_cache;
    size_t width = 0;
    size_t rollback = 0;
    for (size_t i = 0; i < size; ++i)
    {
        /// Quickly skip regular ASCII
        if constexpr (std::endian::native == std::endian::little)
        {
            /// At a byte that is not printable ASCII, e.g. every byte of a multi-byte character, the blocks
            /// cannot skip anything, and the mask is expensive to build on ARM, which has no `movemask`.
            if (isPrintableASCII(data[i]))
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
        }

        while (i < size && isPrintableASCII(data[i]))
        {
            ++width;
            ++i;
        }

        /// Now i points to position in bytes after regular ASCII sequence
        /// and if width > limit, then (width - limit) is the number of extra ASCII characters after width limit.

        if (mode == BytesBeforeLimit && width > limit)
            return i - (width - limit);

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

                    // special treatment for '\t' and for an SGR sequence
                    size_t next_width = width;
                    size_t sgr_size = 0;
                    if (decoder.codepoint == '\x1b' && matchSGRSequence(data + i, size - i, sgr_size) == SGRSequence::Complete)
                        i += sgr_size - 1;
                    else if (decoder.codepoint == '\t')
                        next_width += 8 - (prefix + width) % 8;
                    else
                        next_width += width_cache.get(decoder.codepoint);

                    if (mode == BytesBeforeLimit && next_width > limit)
                        return i - rollback;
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
    return (mode == BytesBeforeLimit) ? size : width;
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
