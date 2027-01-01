#pragma once

#include <Common/VectorWithMemoryTracking.h>
#include <base/defines.h>
#include <base/types.h>

#include <algorithm>
#include <span>
#include <string>
#include <string_view>

/// The line editor keeps the text as a sequence of code points, so that a position in the text is a number
/// of characters, and converts it from and to UTF-8 at its boundaries. A code point is `UInt32`, as everywhere
/// in the code base, and a key is `UInt32` too: a code point or a code above the range of Unicode (see `Key.h`).

namespace DB::LineEditor
{

using Text = VectorWithMemoryTracking<UInt32>;
/// A part of a text that is owned by something else.
using TextView = std::span<const UInt32>;

/// What a string has and a vector does not: the same operations by positions instead of iterators.

inline constexpr size_t TEXT_END = static_cast<size_t>(-1);

/// The part of the text from the position, of at most `count` code points.
inline TextView subText(TextView text, size_t pos, size_t count = TEXT_END)
{
    chassert(pos <= text.size());
    pos = std::min(pos, text.size());
    return text.subspan(pos, std::min(count, text.size() - pos));
}

inline Text toText(TextView text)
{
    return Text(text.begin(), text.end());
}

inline void appendText(Text & text, TextView what)
{
    text.insert(text.end(), what.begin(), what.end());
}

inline void insertText(Text & text, size_t pos, TextView what)
{
    chassert(pos <= text.size());
    pos = std::min(pos, text.size());
    text.insert(text.begin() + static_cast<ptrdiff_t>(pos), what.begin(), what.end());
}

/// Removes at most `count` code points from the position.
inline void eraseText(Text & text, size_t pos, size_t count = TEXT_END)
{
    chassert(pos <= text.size());
    pos = std::min(pos, text.size());
    count = std::min(count, text.size() - pos);
    const auto begin = text.begin() + static_cast<ptrdiff_t>(pos);
    text.erase(begin, begin + static_cast<ptrdiff_t>(count));
}

inline bool equalText(TextView lhs, TextView rhs)
{
    return std::ranges::equal(lhs, rhs);
}

inline bool endsWith(TextView text, TextView suffix)
{
    return text.size() >= suffix.size() && equalText(text.last(suffix.size()), suffix);
}

/// For the hash tables with parts of texts as the keys.
struct TextViewHash
{
    size_t operator()(TextView text) const
    {
        return std::hash<std::string_view>()(std::string_view(reinterpret_cast<const char *>(text.data()), text.size_bytes()));
    }
};

struct TextViewEqual
{
    bool operator()(TextView lhs, TextView rhs) const { return equalText(lhs, rhs); }
};

/// Whether the code point is one of the characters of the string, which are ASCII.
constexpr bool isOneOf(UInt32 c, std::string_view characters)
{
    return c < 0x80 && characters.contains(static_cast<char>(c));
}

constexpr UInt32 REPLACEMENT_CHARACTER = 0xFFFD;

/// Decodes UTF-8. Every byte that is not a part of a well-formed sequence becomes U+FFFD,
/// so the result has a character for everything that was in the input.
Text decodeUTF8(std::string_view text);

/// Appends the UTF-8 encoding of a code point. A value that is not a Unicode scalar value
/// (a surrogate or a value above U+10FFFF) is encoded as U+FFFD, so the result is always valid UTF-8.
void appendUTF8(std::string & out, UInt32 code_point);
void appendUTF8(std::string & out, TextView text);
std::string encodeUTF8(TextView text);

/// A control character of the C0 or C1 set, or `DEL`.
constexpr bool isControlCode(UInt32 c)
{
    return c < 0x20 || (c >= 0x7F && c <= 0x9F);
}

/// The key that produces a control character together with `Ctrl`: `A` for 0x01, `M` for 0x0D,
/// and the digits `3` to `7` for the codes from 0x1B to 0x1F, as terminals do.
constexpr UInt32 controlToKey(UInt32 c)
{
    return c < 27 ? c + 0x40 : c + 0x18;
}

/// The second character of the caret notation of a control character: `^A` for 0x01, `^[` for `ESC`,
/// `^?` for `DEL`. The control characters of the C1 set have no caret notation, they are shown as `^?` too.
constexpr UInt32 controlToCaret(UInt32 c)
{
    return c < 0x20 ? c + 0x40 : '?';
}

/// The number of terminal columns that a printable character takes: zero for a combining one, two for a wide one.
int characterWidth(UInt32 c);

bool isUpperCase(UInt32 c);
bool isLowerCase(UInt32 c);
bool isWhitespace(UInt32 c);
UInt32 toUpperCase(UInt32 c);
UInt32 toLowerCase(UInt32 c);

inline bool equalIgnoringCase(UInt32 lhs, UInt32 rhs)
{
    return toLowerCase(lhs) == toLowerCase(rhs);
}

bool hasUpperCase(TextView text);

}
