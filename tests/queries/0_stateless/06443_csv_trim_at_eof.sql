SET input_format_csv_trim_whitespaces = 1;

-- Compare fields ending at a delimiter, newline and EOF.
SELECT x, a, b, length(b)
FROM format(CSV, 'x UInt8, a String, b String', '1,ab  ,cd\t\n2,ab\t,ef \t')
ORDER BY x;

SELECT x, s
FROM format(CSV, 'x UInt8, s FixedString(2)', '1,ab  \n2,cd\t\n3,ef \t')
ORDER BY x;

-- Preserve quoted whitespace, including in the value before an empty field.
SELECT x, hex(s), length(s)
FROM format(CSV, 'x UInt8, s String', '1,"a \t"\n2,\n3,"b\t "')
ORDER BY x
SETTINGS input_format_csv_empty_as_default = 0;

SET input_format_csv_trim_whitespaces = 0;

SELECT hex(s) FROM format(CSV, 's String', 'ef \t');
SELECT hex(s) FROM format(CSV, 's FixedString(4)', 'ef \t');
