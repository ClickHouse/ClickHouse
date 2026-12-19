-- With `input_format_skip_duplicated_fields`, a repeated field holding the MongoDB shell `ISODate("...")`
-- wrapper keeps its first value, whether the repeat comes before or after the other declared columns.

SET session_timezone = 'UTC';
SET input_format_skip_duplicated_fields = 1;

SELECT * FROM format(JSONEachRow, 'ts DateTime64(3), id UInt8', '{"ts":ISODate("2024-05-29T23:16:12.256Z"),"ts":ISODate("2024-05-30T23:16:12.256Z"),"id":1}');
SELECT * FROM format(JSONEachRow, 'ts DateTime64(3), id UInt8', '{"ts":new ISODate("2024-05-29T23:16:12.256Z"),"ts":new ISODate("2024-05-30T23:16:12.256Z"),"id":2}');
SELECT * FROM format(JSONEachRow, 'ts DateTime64(3), id UInt8', '{"id":3,"ts":ISODate("2024-05-29T23:16:12.256Z"),"ts":ISODate("2024-05-30T23:16:12.256Z")}');
SELECT * FROM format(JSONEachRow, 'ts DateTime64(3), id UInt8', '{"id":4,"ts":new ISODate("2024-05-29T23:16:12.256Z"),"ts":new ISODate("2024-05-30T23:16:12.256Z")}');

-- The same with `input_format_skip_unknown_fields` off, where every repeat is looked up by name.
SELECT * FROM format(JSONEachRow, 'ts DateTime64(3), id UInt8', '{"id":5,"ts":ISODate("2024-05-29T23:16:12.256Z"),"ts":new ISODate("2024-05-30T23:16:12.256Z")}') SETTINGS input_format_skip_unknown_fields = 0;

-- Without the setting a repeated field is still an error.
SELECT * FROM format(JSONEachRow, 'ts DateTime64(3), id UInt8', '{"ts":ISODate("2024-05-29T23:16:12.256Z"),"ts":ISODate("2024-05-30T23:16:12.256Z"),"id":6}') SETTINGS input_format_skip_duplicated_fields = 0; -- { serverError INCORRECT_DATA }
