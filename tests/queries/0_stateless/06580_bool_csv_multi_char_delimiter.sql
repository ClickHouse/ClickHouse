-- `Bool` in a CSV field that ends with a delimiter of several characters.

SET format_custom_escaping_rule = 'CSV', format_custom_field_delimiter = '||', format_custom_row_after_delimiter = ';;';

SELECT * FROM format(CustomSeparated, 'b Bool, s String, n Nullable(Bool)', 'true||x||false;;F||y||1;;0||z||\\N;;');
SELECT * FROM format(CustomSeparated, 'true||x||false;;false||y||true;;');

-- The first element of a tuple ends with a comma.
SELECT * FROM format(CustomSeparated, 't Tuple(Bool, Bool), s String', 'true,false||x;;');

SELECT * FROM format(Template, 'b Bool, s String, c Bool', 'true||x**false;;')
SETTINGS format_template_row_format = '${b:CSV}||${s:CSV}**${c:CSV};;', format_template_rows_between_delimiter = '';

SELECT * FROM format(CustomSeparated, 'b Bool, s String', 'truex||x;;'); -- { serverError CANNOT_PARSE_BOOL }
SELECT * FROM format(CustomSeparated, 'b Bool, s String', 'true|x||y;;'); -- { serverError CANNOT_PARSE_INPUT_ASSERTION_FAILED }
