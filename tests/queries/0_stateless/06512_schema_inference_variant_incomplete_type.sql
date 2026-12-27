-- Schema inference must not keep an incomplete type (an empty array is `Array(Nothing)`) as an alternative of a `Variant`,
-- because such a column cannot be read. The column falls back to the default type, like for a column with only empty arrays.

SET input_format_try_infer_variants = 1;

SELECT 'CSV';
DESCRIBE format(CSV, '"2020-01-01"\n"[]"\n');
SELECT * FROM format(CSV, '"2020-01-01"\n"[]"\n');
DESCRIBE format(CSV, '"x"\n"[]"\n') SETTINGS input_format_csv_detect_header = 0;
SELECT * FROM format(CSV, '"x"\n"[]"\n') SETTINGS input_format_csv_detect_header = 0;
DESCRIBE format(CSV, '"2020-01-01"\n"[[]]"\n');
SELECT * FROM format(CSV, '"2020-01-01"\n"[[]]"\n');

SELECT 'TSV';
DESCRIBE format(TSV, '2020-01-01\n[]\n');
SELECT * FROM format(TSV, '2020-01-01\n[]\n');

SELECT 'Complete alternatives are kept';
DESCRIBE format(CSV, '"2020-01-01"\n"[1]"\n');
SELECT * FROM format(CSV, '"2020-01-01"\n"[1]"\n');
DESCRIBE format(CSV, '"[[1], [\'a\']]"\n"[[1], []]"\n');
SELECT * FROM format(CSV, '"[[1], [\'a\']]"\n"[[1], []]"\n');
DESCRIBE format(JSONEachRow, '{"a" : "2020-01-01"}\n{"a" : []}\n');
SELECT * FROM format(JSONEachRow, '{"a" : "2020-01-01"}\n{"a" : []}\n');

SELECT 'Values';
DESCRIBE format(Values, $$('2020-01-01'),([])$$); -- { serverError CANNOT_EXTRACT_TABLE_STRUCTURE }
