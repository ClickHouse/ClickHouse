-- A `DateTime64` value that is out of range in a text format is an input error (`DECIMAL_OVERFLOW`):
-- a row with it is skipped when `input_format_allow_errors_num` / `input_format_allow_errors_ratio` permit it,
-- and it is rejected otherwise. It does not depend on the format, or on how the value is written.

CREATE TABLE datetime64_overflow (ts DateTime64(9, 'UTC')) ENGINE = Memory;

SET date_time_input_format = 'basic', input_format_parallel_parsing = 0;
SET input_format_allow_errors_num = 1, input_format_allow_errors_ratio = 0.5;

INSERT INTO datetime64_overflow FORMAT JSONEachRow
{"ts":"2001-01-01 00:00:00"}
{"ts":"2262-04-11 23:47:16.854775808"}
{"ts":"2002-01-01 00:00:00"}
{"ts":"2262-04-11 23:47:16.854775807"}

SELECT ts FROM datetime64_overflow ORDER BY ts;

DROP TABLE datetime64_overflow;

SELECT 'JSONEachRow, a string';
SELECT ts FROM format(JSONEachRow, 'ts DateTime64(9, \'UTC\')', '{"ts":"2001-01-01 00:00:00"}\n{"ts":"2262-04-11 23:47:16.854775808"}\n{"ts":"2002-01-01 00:00:00"}');

SELECT 'JSONEachRow, a number';
SELECT ts FROM format(JSONEachRow, 'ts DateTime64(9, \'UTC\')', '{"ts":978307200}\n{"ts":9223372037}\n{"ts":1009843200}');

SELECT 'JSONEachRow, inside an Array of Nullable';
SELECT a FROM format(JSONEachRow, 'a Array(Nullable(DateTime64(9, \'UTC\')))', '{"a":["2001-01-01 00:00:00",null]}\n{"a":["2262-04-11 23:47:16.854775808"]}\n{"a":["2002-01-01 00:00:00"]}');

SELECT 'JSONCompactEachRow';
SELECT ts FROM format(JSONCompactEachRow, 'ts DateTime64(9, \'UTC\')', '["2001-01-01 00:00:00"]\n["2262-04-11 23:47:16.854775808"]\n["2002-01-01 00:00:00"]');

SELECT 'CSV';
SELECT ts FROM format(CSV, 'ts DateTime64(9, \'UTC\')', '2001-01-01 00:00:00\n2262-04-11 23:47:16.854775808\n2002-01-01 00:00:00\n');

SELECT 'CSV, quoted';
SELECT ts FROM format(CSV, 'ts DateTime64(9, \'UTC\')', '"2001-01-01 00:00:00"\n"2262-04-11 23:47:16.854775808"\n"2002-01-01 00:00:00"\n');

SELECT 'TSV';
SELECT ts FROM format(TSV, 'ts DateTime64(9, \'UTC\')', '2001-01-01 00:00:00\n2262-04-11 23:47:16.854775808\n2002-01-01 00:00:00\n');

SELECT 'TSV, a number';
SELECT ts FROM format(TSV, 'ts DateTime64(9, \'UTC\')', '978307200\n9223372037\n1009843200\n');

SELECT 'TSV, best_effort';
SELECT ts FROM format(TSV, 'ts DateTime64(9, \'UTC\')', '2001-01-01 00:00:00\n2262-04-11 23:47:16.854775808\n2002-01-01 00:00:00\n') SETTINGS date_time_input_format = 'best_effort';

SELECT 'The second such row is over the allowance';
SELECT ts FROM format(TSV, 'ts DateTime64(9, \'UTC\')', '2262-04-11 23:47:16.854775808\n2262-04-11 23:47:16.854775809\n2002-01-01 00:00:00\n'); -- { serverError DECIMAL_OVERFLOW }

SELECT 'Without the allowance';
SET input_format_allow_errors_num = 0, input_format_allow_errors_ratio = 0;

SELECT ts FROM format(JSONEachRow, 'ts DateTime64(9, \'UTC\')', '{"ts":"2262-04-11 23:47:16.854775808"}'); -- { serverError DECIMAL_OVERFLOW }
SELECT ts FROM format(JSONEachRow, 'ts DateTime64(9, \'UTC\')', '{"ts":9223372037}'); -- { serverError DECIMAL_OVERFLOW }
SELECT ts FROM format(CSV, 'ts DateTime64(9, \'UTC\')', '2262-04-11 23:47:16.854775808\n'); -- { serverError DECIMAL_OVERFLOW }
SELECT ts FROM format(TSV, 'ts DateTime64(9, \'UTC\')', '2262-04-11 23:47:16.854775808\n'); -- { serverError DECIMAL_OVERFLOW }

SELECT 'Values: the value is not retried as an expression';
SELECT ts FROM format(Values, 'ts DateTime64(9, \'UTC\')', '(\'2262-04-11 23:47:16.854775808\')'); -- { serverError DECIMAL_OVERFLOW }
SELECT ts FROM format(Values, 'ts DateTime64(9, \'UTC\')', '(9223372037)'); -- { serverError DECIMAL_OVERFLOW }
