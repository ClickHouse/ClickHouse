SET input_format_csv_detect_header = 0;
SET input_format_csv_trim_whitespaces = 0;

SELECT hex(a), hex(b) FROM format(CSV, 'a String, b String', ' x , y \n\tz,\tw')
ORDER BY a SETTINGS input_format_csv_allow_variable_number_of_columns = 0;

SET input_format_csv_allow_variable_number_of_columns = 1;

SELECT hex(a), hex(b) FROM format(CSV, 'a String, b String', ' x , y \n\tz,\tw')
ORDER BY a;

-- Missing and extra fields, with a final unterminated row.
SELECT hex(a), concat('[', b, ']') FROM format(CSVWithNames, 'a String, b String', 'a,b\r\n x, y,extra\r\n z')
ORDER BY a;

-- Both empty and whitespace-only lines supply defaults.
SELECT count(), countIf(a = '' AND b = ''), max(hex(a))
FROM format(CSV, 'a String, b String', '\n \t\n x,y\n');

SET input_format_csv_trim_whitespaces = 1;

SELECT hex(a), hex(b) FROM format(CSV, 'a String, b String', ' x , y \r\n\tz,\tw')
ORDER BY a;
