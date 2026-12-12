-- A row with a `FixedArray` of a wrong size in a text format is a parse error, so it can be skipped
-- with `input_format_allow_errors_num` like any other malformed row.

SELECT * FROM format(JSONEachRow, 'x FixedArray(2, UInt8)', '{"x":[1]}\n{"x":[2,3]}')
SETTINGS input_format_allow_errors_num = 1, input_format_allow_errors_ratio = 1;

SELECT * FROM format(CSV, 'x FixedArray(2, UInt8)', '"[1,2,3]"\n"[4,5]"')
SETTINGS input_format_allow_errors_num = 1;

SELECT * FROM format(TSV, 'x FixedArray(2, UInt8)', '[1]\n[6,7]')
SETTINGS input_format_allow_errors_num = 1;

SELECT * FROM format(JSONEachRow, 'x FixedArray(2, 2, UInt8)', '{"x":[[1,2],[3]]}\n{"x":[[1,2],[3,4]]}')
SETTINGS input_format_allow_errors_num = 1;

-- Without the settings, the error is reported.
SELECT * FROM format(JSONEachRow, 'x FixedArray(2, UInt8)', '{"x":[1]}'); -- { serverError CANNOT_READ_ARRAY_FROM_TEXT }
