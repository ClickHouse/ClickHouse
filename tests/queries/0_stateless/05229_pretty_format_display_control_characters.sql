-- Non-printable control characters are displayed as Unicode "Control Pictures" in the `Pretty*`
-- formats too, not only in `Vertical` (issue #85179).

SET output_format_pretty_display_footer_column_names = 0;
SET output_format_pretty_color = 0;
-- Test the `Pretty*` formats themselves, not the fallback to `Vertical`.
SET output_format_pretty_fallback_to_vertical = 0;

-- The table outline is preserved, because every Control Picture takes exactly one visible position,
-- while the raw control character takes none.
SELECT 'hello\0world' AS value FORMAT PrettyCompact;
-- A tab is never replaced: a terminal advances to the next tab stop, and `computeWidth` measures
-- it that way, so the value is left alone.
SELECT 'tab\there' AS value FORMAT PrettyCompact;
SELECT 'delete\x7Fchar' AS value FORMAT PrettyCompact;
SELECT '\x01\x02\x03' AS value FORMAT PrettyCompact;

-- The other `Pretty` styles behave the same way.
SELECT 'nul\0here' AS value FORMAT Pretty;
SELECT 'nul\0here' AS value FORMAT PrettySpace;

-- Control characters in column names are displayed as well, and their Control Pictures are taken
-- into account when the columns are padded to the same width.
SELECT 1 AS `sohere\x01` FORMAT PrettyCompact;
SELECT 1 AS `nul\0name`, 2 AS ok FORMAT PrettyCompact;
-- A line feed in a column name is replaced as well, unlike one in a value: the header and the
-- footer are a single line, so it would only deform the table.
SELECT 1 AS `line\nbreak`, 2 AS ok FORMAT PrettyCompact;

-- A line feed is never replaced: it becomes a new line of the table cell...
SELECT 'line\nbreak' AS value FORMAT PrettyCompact;
-- ...or, with multi-line fields off, is emitted as is so that the value stays easy to copy-paste.
SELECT 'line\nbreak' AS value FORMAT PrettyCompact SETTINGS output_format_pretty_multiline_fields = 0;

-- `ESC` is replaced, so that the data cannot take control of the terminal, unless it starts a
-- complete SGR sequence, which only sets the colors and the style (issue #138612).
SELECT 'a\x1b(0qqq\x1b[?1049h\x1b[31mred\x1b[0m\x00' AS s FORMAT PrettyCompact;
SELECT 'a\x1b(0qqq\x1b[?1049h\x1b[31mred\x1b[0m\x00' AS s FORMAT PrettyCompact SETTINGS output_format_pretty_color = 1;
-- An SGR sequence takes no visible position, so the table outline is preserved.
SELECT '\x1b[31mred\x1b[0m' AS value FORMAT PrettyCompact;
SELECT '\x1b[m\x1b[38;5;196mA\x1b[38;2;255;0;0;1;3;4;9mB\x1b[4:3mC\x1b[0m' AS value FORMAT PrettyCompact;
-- Any other `ESC` is replaced alone, and the bytes after it are text. So is an SGR sequence that
-- the value ends in the middle of.
SELECT '\x1b[2J|\x1b[?25l|\x1b]0;t\x07|\x1bc|\x1b=|\x1b[>4;2m|\x1b[31;?m|\x1b\x1b[1mX\x1b[0m|\x1b' AS value FORMAT PrettyCompact;
SELECT 'x\x1b[31' AS value FORMAT PrettyCompact;
-- The C1 controls and the bytes that are not UTF-8 are shown as U+FFFD.
SELECT 'a\xC2\x9B2Jb\xC2\x85c' AS c1, 'a\xFFb\x9Bc' AS not_utf8 FORMAT PrettyCompact;
-- The same in the column names.
SELECT 1 AS `n\x1b[2Jm`, 2 AS ok FORMAT PrettyCompact;
SELECT 1 AS `\x1b[1mbold\x1b[0m`, 2 AS ok FORMAT PrettyCompact;
-- A value cut to the maximum width keeps the SGR sequences of the part that is shown.
SELECT 'ab\x1b[38;5;196mcdef' AS s FORMAT PrettyCompact
SETTINGS output_format_pretty_max_value_width = 3, output_format_pretty_max_value_width_apply_for_single_value = 1;

-- Trailing whitespace is still highlighted, including a carriage return, whose picture form gets
-- the highlighting: it is detected on the bytes before the replacement, in one pass.
SELECT 'spaces  ' AS a, 'tab\t' AS b, 'cr\r' AS c, 'mixed \t\r' AS d FORMAT PrettyCompact
SETTINGS output_format_pretty_color = 1, output_format_pretty_highlight_trailing_spaces = 1;

-- The trailing whitespace of each line of a multi-line value is highlighted on its own.
SELECT 'a\t\nbb  \nccc' AS v FORMAT PrettyCompact
SETTINGS output_format_pretty_color = 1, output_format_pretty_highlight_trailing_spaces = 1;

-- Multi-byte UTF-8 characters are preserved.
SELECT 'snowman ☃ and é' AS value FORMAT PrettyCompact;

-- The setting can be disabled to print raw bytes (the old behavior).
SELECT 'nul\0here' AS value FORMAT PrettyCompact SETTINGS output_format_pretty_display_control_characters = 0;
-- Then `ESC` is printed as is, and the bytes after one that does not start an SGR sequence take
-- visible positions.
SELECT 'a\x1b[1Cb' AS value FORMAT PrettyCompact SETTINGS output_format_pretty_display_control_characters = 0;

-- The name of a named `Tuple` column displayed above its subcolumns gets the same treatment as any
-- other column name, including the line feed, and so do the names of its elements.
SELECT (1, 2)::Tuple(x UInt8, y UInt8) AS `a\nb` FORMAT PrettyCompact;
SELECT (1, 2)::Tuple(`x\0`  UInt8, y UInt8) AS `t\x01` FORMAT Pretty;
