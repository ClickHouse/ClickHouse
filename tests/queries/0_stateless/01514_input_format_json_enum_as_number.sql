-- Tags: no-fasttest

DROP TABLE IF EXISTS table_with_enum_column_for_json_insert;

CREATE TABLE table_with_enum_column_for_json_insert (
    Id Int32,
    Value Enum('ef' = 1, 'es' = 2)
) ENGINE=Memory();

INSERT INTO table_with_enum_column_for_json_insert FORMAT JSONEachRow {"Id":102,"Value":2}

SELECT * FROM table_with_enum_column_for_json_insert;

-- A number outside the range of the Enum type is not an element and must not wrap onto one.
SELECT * FROM format(JSONEachRow, 'Id Int32, Value Enum(''ef'' = 1, ''es'' = 2)', '{"Id":103,"Value":258}'); -- { serverError CANNOT_PARSE_NUMBER }
SELECT * FROM format(JSONEachRow, 'Id Int32, Value Enum(''ef'' = 1, ''es'' = 2)', '{"Id":104,"Value":-255}'); -- { serverError CANNOT_PARSE_NUMBER }
SELECT * FROM format(JSONEachRow, 'e Enum16(''c'' = 600)', '{"e":66136}'); -- { serverError CANNOT_PARSE_NUMBER }
SELECT * FROM format(JSONEachRow, 'e Nullable(Enum(''ef'' = 1, ''es'' = 2))', '{"e":258}'); -- { serverError CANNOT_PARSE_NUMBER }
-- It is a parse error, so the row can be skipped.
SELECT * FROM format(JSONEachRow, 'e Enum(''ef'' = 1, ''es'' = 2)', '{"e":258}\n{"e":2}') SETTINGS input_format_allow_errors_num = 1;
-- The bounds of the underlying type still parse.
SELECT * FROM format(JSONEachRow, 'e Enum8(''lo'' = -128, ''hi'' = 127)', '{"e":-128} {"e":127}');
SELECT * FROM format(JSONEachRow, 'e Enum16(''lo'' = -32768, ''hi'' = 32767)', '{"e":-32768} {"e":32767}');

DROP TABLE IF EXISTS table_with_enum_column_for_json_insert;
