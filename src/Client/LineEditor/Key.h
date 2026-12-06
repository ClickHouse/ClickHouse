#pragma once

/// Codes of key presses, as the line editor gets them from the terminal.
///
/// A key press is a `char32_t`: a Unicode code point for a key that produces a character, or one of the
/// codes above the Unicode range for a key that does not (arrows, `Home`, `F1`, ...), combined with the
/// modifier bits. A control character is reported as the corresponding letter with the `Control`
/// modifier: the byte `0x01` is `control('A')`, the Enter key (`0x0D`) is `control('M')`.

namespace DB::LineEditor::Key
{

constexpr char32_t BASE = 0x0010FFFF + 1;
constexpr char32_t BASE_SHIFT = 0x01000000;
constexpr char32_t BASE_CONTROL = 0x02000000;
constexpr char32_t BASE_META = 0x04000000;
constexpr char32_t MODIFIERS = BASE_SHIFT | BASE_CONTROL | BASE_META;

constexpr char32_t ESCAPE = 27;
constexpr char32_t PAGE_UP = BASE + 1;
constexpr char32_t PAGE_DOWN = BASE + 2;
constexpr char32_t DOWN = BASE + 3;
constexpr char32_t UP = BASE + 4;
constexpr char32_t LEFT = BASE + 5;
constexpr char32_t RIGHT = BASE + 6;
constexpr char32_t HOME = BASE + 7;
constexpr char32_t END = BASE + 8;
constexpr char32_t DELETE = BASE + 9;
constexpr char32_t INSERT = BASE + 10;
constexpr char32_t F1 = BASE + 11;
constexpr char32_t F2 = F1 + 1;
constexpr char32_t F3 = F1 + 2;
constexpr char32_t F4 = F1 + 3;
constexpr char32_t F5 = F1 + 4;
constexpr char32_t F6 = F1 + 5;
constexpr char32_t F7 = F1 + 6;
constexpr char32_t F8 = F1 + 7;
constexpr char32_t F9 = F1 + 8;
constexpr char32_t F10 = F1 + 9;
constexpr char32_t F11 = F1 + 10;
constexpr char32_t F12 = F1 + 11;
/// The marker that a terminal in the bracketed paste mode sends before the pasted text, and the one after it.
constexpr char32_t PASTE_START = BASE + 36;
constexpr char32_t PASTE_FINISH = BASE + 37;
/// An escape sequence that is well-formed but does not denote a key that the editor knows.
constexpr char32_t UNKNOWN = BASE + 38;

constexpr char32_t shift(char32_t key) { return key | BASE_SHIFT; }
constexpr char32_t control(char32_t key) { return key | BASE_CONTROL; }
constexpr char32_t meta(char32_t key) { return key | BASE_META; }

constexpr char32_t BACKSPACE = control('H');
constexpr char32_t TAB = control('I');
constexpr char32_t ENTER = control('M');

}
