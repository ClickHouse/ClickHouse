-- The MongoDB shell `ISODate("...")` wrapper is accepted by a declared `DateTime64` with the `JSON`
-- escaping rule, so automatic header detection (on by default) must tokenize it as well.

SET format_custom_escaping_rule = 'JSON', format_custom_field_delimiter = ',', format_custom_row_after_delimiter = '\n', input_format_custom_detect_header = 1;

SELECT * FROM format(CustomSeparated, 'id UInt8, ts DateTime64(3, \'UTC\')', $$1,ISODate("2024-05-29T23:16:12.256Z")
2,new ISODate("2024-05-29T23:16:13Z")
$$);

SELECT * FROM format(CustomSeparatedIgnoreSpaces, 'id UInt8, ts DateTime64(3, \'UTC\')', $$1, ISODate("2024-05-29T23:16:12.256Z")
2, new ISODate("2024-05-29T23:16:13Z")
$$);

-- The first row is a detected header with names, the second row is data.
SELECT * FROM format(CustomSeparated, 'id UInt8, ts DateTime64(3, \'UTC\')', $$"id","ts"
1,ISODate("2024-05-29T23:16:12.256Z")
2,new ISODate("2024-05-29T23:16:13Z")
$$);

SELECT * FROM format(CustomSeparatedWithNames, 'id UInt8, ts DateTime64(3, \'UTC\')', $$"id","ts"
1,ISODate("2024-05-29T23:16:12.256Z")
$$);

-- Schema inference stays strict.
SELECT * FROM format(CustomSeparated, $$1,ISODate("2024-05-29T23:16:12.256Z")
$$); -- { serverError INCORRECT_DATA,CANNOT_EXTRACT_TABLE_STRUCTURE }
