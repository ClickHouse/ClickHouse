#pragma once

#include <base/types.h>

#include <IO/WriteBuffer.h>


namespace DB
{

class Chunk;
class IColumn;
struct FormatSettings;

/// Prints text describing the number in the form of: -- 12.34 million
void writeReadableNumberTip(WriteBuffer & out, const IColumn & column, size_t row, const FormatSettings & settings, bool color, size_t max_width = SIZE_MAX);

/// Underscores digit groups related to thousands using terminal ANSI escape sequences.
String highlightDigitGroups(String source);

/// Highlights and underscores trailing spaces using ANSI escape sequences.
String highlightTrailingSpaces(String source);

/// Makes the controls in `source` visible (see `sanitizeTerminalOutput` with `keep_sgr`): the C0
/// controls and DEL become their Unicode "Control Pictures", the C1 controls and the bytes that are
/// not UTF-8 become U+FFFD. `TAB`, the line feed (a multi-line value is read and copy-pasted across
/// lines) and a complete SGR sequence (it only sets the colors and the style of the text) are kept.
/// With `highlight_trailing_whitespace`, trailing whitespace is also highlighted the same way as
/// `highlightTrailingSpaces` does. It has to happen in one pass here, because the trailing
/// whitespace must be detected on the pre-replacement bytes: after the replacement, a trailing
/// carriage return, form feed or vertical tab is a Control Picture that the highlighter would not
/// recognize.
/// With `replace_line_feeds`, the line feed is replaced as well. The column names use it: a name is
/// rendered on a single line by construction - padded to a fixed width by `Vertical`, and put into
/// the one-line header and footer by the `Pretty*` formats - so there a line feed only deforms the
/// output instead of breaking the line in a meaningful way.
/// With `sanitize_for_terminal`, no SGR sequence is kept either, so the only ones in the result are
/// those of the highlighting (see `FormatSettings::sanitize_data_for_terminal`).
String replaceControlCharactersWithPictures(
    String source, bool highlight_trailing_whitespace, bool replace_line_feeds, bool sanitize_for_terminal);

/// If the visible width of the name is longer than `cut_to` + `hysteresis`,
/// and it isn't a proper identifier, truncate it to `cut_to`
/// by cutting it in the middle and replacing with a single filler character (ascii or unicode).
std::pair<String, size_t> truncateName(String name, size_t cut_to, size_t hysteresis, bool ascii);

}
