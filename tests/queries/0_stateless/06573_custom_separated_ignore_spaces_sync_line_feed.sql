-- After a row with an error, `CustomSeparatedIgnoreSpaces` must find a row-between delimiter that starts with a line feed.
SET format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = ',', format_custom_row_before_delimiter = '(', format_custom_row_after_delimiter = ')';
SET input_format_custom_detect_header = 0, input_format_allow_errors_num = 1;

SET format_custom_row_between_delimiter = '\n';
SELECT groupArray(a) FROM format(CustomSeparated, 'a UInt64, b UInt64', '(1,1)\n(x,2)\n(3,3)\n(4,4)\n');
SELECT groupArray(a) FROM format(CustomSeparatedIgnoreSpaces, 'a UInt64, b UInt64', '(1,1)\n(x,2)\n(3,3)\n(4,4)\n');
SELECT groupArray(a) FROM format(CustomSeparatedIgnoreSpaces, 'a UInt64, b UInt64', ' ( 1 , 1 ) \n ( x , 2 ) \n ( 3 , 3 ) \n ( 4 , 4 ) ');

SET format_custom_row_between_delimiter = '\r\n';
SELECT groupArray(a) FROM format(CustomSeparatedIgnoreSpaces, 'a UInt64, b UInt64', '(1,1)\r\n(x,2)\r\n(3,3)\r\n(4,4)');

SET format_custom_row_between_delimiter = '\n;';
SELECT groupArray(a) FROM format(CustomSeparatedIgnoreSpaces, 'a UInt64, b UInt64', '(1,1)\n;(x,2)\n;(3,3)\n;(4,4)');

-- Line feeds after the last row are still skipped.
SET format_custom_row_between_delimiter = '';
SELECT groupArray(a) FROM format(CustomSeparatedIgnoreSpaces, 'a UInt64, b UInt64', '(1,1)(2,2)(x,3)\n\n');

-- A partial match of the row-between delimiter must not be consumed.
SET format_custom_row_between_delimiter = 'ab';
SELECT groupArray(a) FROM format(CustomSeparatedIgnoreSpaces, 'a UInt64, b String', '(1,ok)ab(x,")aabjunk")ab(3,ok)');
