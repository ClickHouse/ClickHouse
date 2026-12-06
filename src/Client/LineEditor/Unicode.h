#pragma once

#include <string>
#include <string_view>

/// The line editor keeps the text as a sequence of code points (`std::u32string`), so that a position
/// in the text is a number of characters, and converts it from and to UTF-8 at its boundaries.

namespace DB::LineEditor
{

constexpr char32_t REPLACEMENT_CHARACTER = 0xFFFD;

/// Decodes UTF-8. Every byte that is not a part of a well-formed sequence becomes U+FFFD,
/// so the result has a character for everything that was in the input.
std::u32string decodeUTF8(std::string_view text);

/// Appends the UTF-8 encoding of a code point. A value that is not a Unicode scalar value
/// (a surrogate or a value above U+10FFFF) is encoded as U+FFFD, so the result is always valid UTF-8.
void appendUTF8(std::string & out, char32_t code_point);
void appendUTF8(std::string & out, std::u32string_view text);
std::string encodeUTF8(std::u32string_view text);

/// A control character of the C0 or C1 set, or `DEL`.
constexpr bool isControlCode(char32_t c)
{
    return c < 0x20 || (c >= 0x7F && c <= 0x9F);
}

/// The key that produces a control character together with `Ctrl`: `A` for 0x01, `M` for 0x0D,
/// and the digits `3` to `7` for the codes from 0x1B to 0x1F, as terminals do.
constexpr char32_t controlToKey(char32_t c)
{
    return c < 27 ? c + 0x40 : c + 0x18;
}

/// The second character of the caret notation of a control character: `^A` for 0x01, `^[` for `ESC`,
/// `^?` for `DEL`. The control characters of the C1 set have no caret notation, they are shown as `^?` too.
constexpr char32_t controlToCaret(char32_t c)
{
    return c < 0x20 ? c + 0x40 : U'?';
}

/// The number of terminal columns that a printable character takes: zero for a combining one, two for a wide one.
int characterWidth(char32_t c);

bool isUpperCase(char32_t c);
bool isLowerCase(char32_t c);
bool isWhitespace(char32_t c);
char32_t toUpperCase(char32_t c);
char32_t toLowerCase(char32_t c);

inline bool equalIgnoringCase(char32_t lhs, char32_t rhs)
{
    return toLowerCase(lhs) == toLowerCase(rhs);
}

bool hasUpperCase(std::u32string_view text);

}
