-- Recovery consumes the end of the bad row, but the next read still expects the separator.
SELECT * FROM format(CustomSeparated, 'a UInt64', '1\n;x\n;3\n;4\n') ORDER BY a
SETTINGS format_custom_row_between_delimiter = ';', input_format_allow_errors_num = 1;

SELECT * FROM format(CustomSeparatedWithNames, 'a UInt64', 'a\n||bad\n||2\n||bad\n||4\n') ORDER BY a
SETTINGS format_custom_row_between_delimiter = '||', input_format_allow_errors_num = 2;

SELECT * FROM format(CustomSeparatedIgnoreSpaces, 'a UInt64', '1\n ;bad\n ;3\n ;4\n') ORDER BY a
SETTINGS format_custom_row_between_delimiter = ';', input_format_allow_errors_num = 1;

-- A row separator can also be the only delimiter.
SELECT * FROM format(CustomSeparated, 'a UInt64', '<1||bad||<3||<4') ORDER BY a
SETTINGS format_custom_row_before_delimiter = '<', format_custom_row_after_delimiter = '', format_custom_row_between_delimiter = '||', input_format_allow_errors_num = 1;
