#pragma once

#include <base/types.h>

/// Codes of key presses, as the line editor gets them from the terminal.
///
/// A key press is a `UInt32`: a Unicode code point for a key that produces a character, or one of the
/// codes above the Unicode range for a key that does not (arrows, `Home`, `F1`, ...), combined with the
/// modifier bits. A control character is reported as the corresponding letter with the `Control`
/// modifier: the byte `0x01` is `control('A')`, the Enter key (`0x0D`) is `control('M')`.

namespace DB::LineEditor::Key
{

constexpr UInt32 BASE = 0x0010FFFF + 1;
constexpr UInt32 BASE_SHIFT = 0x01000000;
constexpr UInt32 BASE_CONTROL = 0x02000000;
constexpr UInt32 BASE_META = 0x04000000;
constexpr UInt32 MODIFIERS = BASE_SHIFT | BASE_CONTROL | BASE_META;

constexpr UInt32 ESCAPE = 27;
constexpr UInt32 PAGE_UP = BASE + 1;
constexpr UInt32 PAGE_DOWN = BASE + 2;
constexpr UInt32 DOWN = BASE + 3;
constexpr UInt32 UP = BASE + 4;
constexpr UInt32 LEFT = BASE + 5;
constexpr UInt32 RIGHT = BASE + 6;
constexpr UInt32 HOME = BASE + 7;
constexpr UInt32 END = BASE + 8;
constexpr UInt32 DELETE = BASE + 9;
constexpr UInt32 INSERT = BASE + 10;
constexpr UInt32 F1 = BASE + 11;
constexpr UInt32 F2 = F1 + 1;
constexpr UInt32 F3 = F1 + 2;
constexpr UInt32 F4 = F1 + 3;
constexpr UInt32 F5 = F1 + 4;
constexpr UInt32 F6 = F1 + 5;
constexpr UInt32 F7 = F1 + 6;
constexpr UInt32 F8 = F1 + 7;
constexpr UInt32 F9 = F1 + 8;
constexpr UInt32 F10 = F1 + 9;
constexpr UInt32 F11 = F1 + 10;
constexpr UInt32 F12 = F1 + 11;
/// The marker that a terminal in the bracketed paste mode sends before the pasted text, and the one after it.
constexpr UInt32 PASTE_START = BASE + 36;
constexpr UInt32 PASTE_FINISH = BASE + 37;
/// An escape sequence that is well-formed but does not denote a key that the editor knows.
constexpr UInt32 UNKNOWN = BASE + 38;

constexpr UInt32 shift(UInt32 key) { return key | BASE_SHIFT; }
constexpr UInt32 control(UInt32 key) { return key | BASE_CONTROL; }
constexpr UInt32 meta(UInt32 key) { return key | BASE_META; }

constexpr UInt32 BACKSPACE = control('H');
constexpr UInt32 TAB = control('I');
constexpr UInt32 ENTER = control('M');

}
