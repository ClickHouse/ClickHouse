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

/// Makes the controls in `source` visible, so that a terminal neither swallows nor interprets them
/// (see `sanitizeTerminalOutput`): the C0 controls and DEL become their Unicode "Control Pictures"
/// (U+2400..U+2421), and the C1 controls and the bytes that are not UTF-8 become U+FFFD.
/// `TAB` and the line feed are kept, because a tab advances to the next tab stop and a multi-line
/// value is meant to be read and copy-pasted across lines. A complete SGR sequence is kept as well,
/// because it only sets the colors and the style of the text, which is how the data can carry a
/// visualization; any other `ESC` is replaced.
/// With `highlight_trailing_whitespace`, trailing whitespace is also highlighted the same way as
/// `highlightTrailingSpaces` does. It has to happen in one pass here, because the trailing
/// whitespace must be detected on the pre-replacement bytes: after the replacement, a trailing
/// carriage return, form feed or vertical tab is a Control Picture that the highlighter would not
/// recognize.
/// With `replace_line_feeds`, the line feed is replaced as well. The column names use it: a name is
/// rendered on a single line by construction - padded to a fixed width by `Vertical`, and put into
/// the one-line header and footer by the `Pretty*` formats - so there a line feed only deforms the
/// output instead of breaking the line in a meaningful way.
/// With `sanitize_for_terminal`, no SGR sequence is kept either. It is for the data that is not
/// trusted to carry escape sequences (see `FormatSettings::sanitize_data_for_terminal`): the only
/// ones in the result are those of the highlighting. There is no default for it, so that every
/// caller has to make the choice.
String replaceControlCharactersWithPictures(
    String source, bool highlight_trailing_whitespace, bool replace_line_feeds, bool sanitize_for_terminal);

/// If the visible width of the name is longer than `cut_to` + `hysteresis`,
/// and it isn't a proper identifier, truncate it to `cut_to`
/// by cutting it in the middle and replacing with a single filler character (ascii or unicode).
std::pair<String, size_t> truncateName(String name, size_t cut_to, size_t hysteresis, bool ascii);

}
