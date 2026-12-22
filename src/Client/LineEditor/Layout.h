#pragma once

#include <Client/LineEditor/Unicode.h>

/// The editor does not ask the terminal where the cursor is: it calculates where every character
/// lands on the screen, and moves the cursor relative to its last known position.
/// These functions do the calculation, for a screen of a given width.

namespace DB::LineEditor
{

/// The position of the cursor. The row is relative to the row where the text begins.
struct ScreenPosition
{
    int column = 0;
    int row = 0;
};

/// Appends what a character of the edited text looks like on the screen: a control character is shown
/// in the caret notation (`^A`, `^[`), a tab as four spaces, any other character as it is.
void appendRendered(Text & out, UInt32 c);

/// Moves the position over a part of the edited text, shown the way `appendRendered` shows it.
void advanceOverEditedText(ScreenPosition & position, TextView text, int screen_columns);

/// Moves the position over a text that is written to the terminal as it is: a prompt, or the edited line
/// that is already rendered, with colors and hints. The sequences that set a color take no space.
///
/// If `rendered` is not null, it gets the text to write: tabs become four spaces, and the color sequences
/// are dropped unless `keep_attributes` (they make no sense in an output that is not a terminal).
///
/// If `wrap_pending` is not null, it is set when the text ends right after the last column of a row: the position
/// is already at the beginning of the next row, but a terminal moves its cursor there only with the next character.
void advanceOverDisplayText(
    ScreenPosition & position,
    TextView text,
    int screen_columns,
    Text * rendered = nullptr,
    bool keep_attributes = true,
    bool * wrap_pending = nullptr);

}
