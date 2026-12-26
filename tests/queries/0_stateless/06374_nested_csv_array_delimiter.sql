-- The outer delimiter separates columns. Array elements still use commas.
SELECT x, y FROM format(CSV, 'x Array(String), y UInt32', '"a,b",1\n')
SETTINGS input_format_csv_arrays_as_nested_csv = 1;

SELECT x, y FROM format(CSV, 'x Array(String), y UInt32', '"a,b"|2\n')
SETTINGS input_format_csv_arrays_as_nested_csv = 1, format_csv_delimiter = '|';

SELECT x, y FROM format(CustomSeparated, 'x Array(String), y UInt32', '"a,b"|3\n')
SETTINGS input_format_csv_arrays_as_nested_csv = 1,
         format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = '|';

-- Keep quoted commas inside elements, and keep the outer delimiter inside the field.
SELECT x, y FROM format(CustomSeparated, 'x Array(String), y UInt32', '"""a,b"",c||d"||4\n')
SETTINGS input_format_csv_arrays_as_nested_csv = 1,
         format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = '||';

SELECT x, y FROM format(CSV, 'x Array(String), y UInt32', '"a,b";5\n')
SETTINGS input_format_csv_arrays_as_nested_csv = 1, format_csv_delimiter = ';', input_format_null_as_default = 0;
