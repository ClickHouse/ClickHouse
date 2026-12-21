-- An empty unquoted value at the end of a row removed the whitespace from the end of the previous value of the column:
-- the whitespace after an unquoted value was trimmed beyond the start of that value.
-- For `String` it made the offsets of the column inconsistent, for `FixedString` it was an exception about a too large value.

SELECT 'String';
SELECT s, length(s) FROM format(CSV, 's String', '"a  "\n\n"b\t"\n\nxyz\n') SETTINGS input_format_csv_empty_as_default = 0;
SELECT x, s, length(s) FROM format(CSV, 'x UInt8, s String', '1,"a  "\n2,\n3,"b\t"\n4,  \n5,xyz\n') SETTINGS input_format_csv_empty_as_default = 0;
SELECT x, s, length(s) FROM format(CSV, 'x UInt8, s String', '1,"a  "\r\n2,\r\n3,"b  "\r\n4,\r\n5,xyz\r\n') SETTINGS input_format_csv_empty_as_default = 0;

SELECT 'Nullable(String)';
SELECT x, s, length(s) FROM format(CSV, 'x UInt8, s Nullable(String)', '1,"a  "\n2,\n3,"b  "\n4,\\N\n5,xyz\n') SETTINGS input_format_csv_empty_as_default = 0;

SELECT 'FixedString';
SELECT x, s, hex(s) FROM format(CSV, 'x UInt8, s FixedString(3)', '1,"a  "\n2,\n3,"b\t "\n4,\n5,xyz\n') SETTINGS input_format_csv_empty_as_default = 0;
SELECT x, s, hex(s) FROM format(CSV, 'x UInt8, s Nullable(FixedString(3))', '1,"a  "\n2,\n3,"b\t "\n4,\\N\n5,xyz\n') SETTINGS input_format_csv_empty_as_default = 0;

SELECT 'The whitespace after an unquoted value is still trimmed';
SELECT x, s, length(s) FROM format(CSV, 'x UInt8, s String', '1,"a  "\n2,b  \n3, c \t\n4,"d"  \n5,  \n6,e\n') SETTINGS input_format_csv_empty_as_default = 0;
SELECT x, s, length(s) FROM format(CSV, 'x UInt8, s String', '1,"a  "\n2,b  \n3, c \t\n4,  \n5,e\n') SETTINGS input_format_csv_empty_as_default = 0, input_format_csv_trim_whitespaces = 0;
