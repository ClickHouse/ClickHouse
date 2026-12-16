#pragma once

#include <string>
#include <base/types.h>

namespace DB::LineEditor
{

/// A color of a character of the edited text, of a hint or of a completion.
///
/// The value is one of the 256 colors of a terminal: the 16 named ones below, the 6x6x6 cube (`rgb666`)
/// or a level of gray (`grayscale`), optionally combined with a background color (`bg`) and with the
/// attributes `bold` and `underline`. `Default` is the color the terminal uses for ordinary text.
enum class Color : UInt32
{
    Black = 0,
    Red = 1,
    Green = 2,
    Brown = 3,
    Blue = 4,
    Magenta = 5,
    Cyan = 6,
    LightGray = 7,
    Gray = 8,
    BrightRed = 9,
    BrightGreen = 10,
    Yellow = 11,
    BrightBlue = 12,
    BrightMagenta = 13,
    BrightCyan = 14,
    White = 15,
    Default = 1u << 16,
};

namespace ColorFlags
{
    constexpr UInt32 BOLD = 1u << 17;
    constexpr UInt32 UNDERLINE = 1u << 18;
    constexpr UInt32 BACKGROUND_COLOR_SET = 1u << 19;
}

/// The values of `Color` are not only the named ones, see above.
constexpr Color makeColor(UInt32 value)
{
    return static_cast<Color>(value); // NOLINT(clang-analyzer-optin.core.EnumCastOutOfRange)
}

/// Combines a foreground color with a background color made by `bg`.
constexpr Color operator|(Color lhs, Color rhs)
{
    return makeColor(static_cast<UInt32>(lhs) | static_cast<UInt32>(rhs));
}

/// Turns a foreground color into the same color of the background.
constexpr Color bg(Color color)
{
    return makeColor(((static_cast<UInt32>(color) & 0xFFu) << 8) | ColorFlags::BACKGROUND_COLOR_SET);
}

constexpr Color bold(Color color)
{
    return makeColor(static_cast<UInt32>(color) | ColorFlags::BOLD);
}

constexpr Color underline(Color color)
{
    return makeColor(static_cast<UInt32>(color) | ColorFlags::UNDERLINE);
}

/// A level of gray, from 0 (the darkest) to 23 (the brightest).
constexpr Color grayscale(UInt32 level)
{
    return makeColor(232 + level % 24);
}

/// A color of the 6x6x6 cube: every component is from 0 to 5.
constexpr Color rgb666(UInt32 red, UInt32 green, UInt32 blue)
{
    return makeColor(16 + (red % 6) * 36 + (green % 6) * 6 + blue % 6);
}

/// Appends the escape sequence that makes a terminal use the color for the text that follows.
void appendColorSequence(std::string & out, Color color);

/// The same sequence as a string.
std::string colorSequence(Color color);

}
