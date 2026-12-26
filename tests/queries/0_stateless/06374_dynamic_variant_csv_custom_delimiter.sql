-- Dynamic and Variant values in CSV fields that end with a multi-character delimiter.

SET format_custom_escaping_rule = 'CSV';
SET format_custom_field_delimiter = '||';

SELECT x, dynamicType(x), y FROM format(CustomSeparated, 'x Dynamic, y UInt32', 'a||1\nb||2\n');

-- An unquoted field can contain the CSV delimiter and a newline, as for String.
SELECT x, dynamicType(x), s, y FROM format(CustomSeparated, 'x Dynamic, s String, y UInt32', 'a,b||a,b||1\nc\nd||c\nd||2\n');

-- The last column ends with the row delimiter.
SELECT x, y, dynamicType(y) FROM format(CustomSeparated, 'x UInt32, y Dynamic', '1||abc;;2||42;;') SETTINGS format_custom_row_after_delimiter = ';;';
SELECT x, y, dynamicType(y) FROM format(CustomSeparated, 'x UInt32, y Dynamic', '1||abc;;2;;') SETTINGS format_custom_row_after_delimiter = ';;', input_format_custom_allow_variable_number_of_columns = 1;

SELECT x, variantType(x), y FROM format(CustomSeparated, 'x Variant(String, UInt64), y UInt32', 'a||1\n5||2\n');

SELECT x, dynamicType(x), y FROM format(CustomSeparated, 'x Dynamic, y UInt32', '2020-01-01 00:00:00||1\n') SETTINGS date_time_input_format = 'best_effort';

SELECT x, dynamicType(x), y FROM format(Template, 'x Dynamic, y UInt32', 'a||1\nb||2') SETTINGS format_template_row_format = '${x:CSV}||${y:CSV}', format_template_rows_between_delimiter = '\n';

-- Elements of an array read as nested CSV end at the delimiter or at the end of the field, as with a one-character delimiter.
SELECT x, y FROM format(CustomSeparated, 'x Array(String), y UInt32', 'a,b||1\n"[""c"",""d""]"||2\n') SETTINGS input_format_csv_arrays_as_nested_csv = 1;
SELECT x, y FROM format(CustomSeparated, 'x Array(String), y UInt32', 'a,b|1\n"[""c"",""d""]"|2\n') SETTINGS input_format_csv_arrays_as_nested_csv = 1, format_custom_field_delimiter = '|';

-- Truncated input still reports the missing delimiter.
SELECT * FROM format(CustomSeparated, 'x UInt32, y String', '1||abc;;2||de') SETTINGS format_custom_row_after_delimiter = ';;'; -- { serverError INCORRECT_DATA }
