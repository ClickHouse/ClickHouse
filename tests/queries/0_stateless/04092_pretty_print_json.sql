-- Tags: no-fasttest
-- Needs rapidjson library
SELECT prettyPrintJSON('{"a":1,"b":"hello"}');
SELECT prettyPrintJSON('{"nested":{"key":"value"}}');
SELECT prettyPrintJSON('[1,2,3]');
SELECT prettyPrintJSON('42');
SELECT prettyPrintJSON('"just a string"');
SELECT prettyPrintJSON('null');
SELECT prettyPrintJSON(NULL);
SELECT prettyPrintJSON('true');
SELECT prettyPrintJSON('{"a":1}', 0);
SELECT prettyPrintJSON('{"a":1,"b":2}', 1);
SELECT prettyPrintJSON('{"a":1}', 32) IS NOT NULL;
-- max indent is 32 to avoid OOM
SELECT prettyPrintJSON('{"a":1}', 33); -- { serverError BAD_ARGUMENTS }
SELECT prettyPrintJSON('not valid json'); -- { serverError BAD_ARGUMENTS }
SELECT prettyPrintJSON('{invalid}'); -- { serverError BAD_ARGUMENTS }
SELECT prettyPrintJSON(''); -- { serverError BAD_ARGUMENTS }
-- Embedded NUL bytes must not silently truncate the input
SELECT prettyPrintJSON(concat('{"a":1}', char(0), 'garbage')); -- { serverError BAD_ARGUMENTS }
SELECT length(prettyPrintJSON(concat(repeat('{"a":', 1000), '1', repeat('}', 1000)))) > 0;
-- Extreme nesting depth: streaming Reader->PrettyWriter pipeline handles this
-- without stack overflow. Use indent=0 to keep output size O(N) instead of O(N^2).
SELECT length(prettyPrintJSON(concat(repeat('{"a":', 100000), '1', repeat('}', 100000)), 0)) > 0;
SELECT prettyPrintJSON('{"a" : ' || number || '}', 2) FROM numbers(5);
-- Numbers are copied as written, without rounding to Float64
SELECT prettyPrintJSON('1.12345678901234567890123456789');
SELECT prettyPrintJSON('123456789012345678901234567890');
SELECT prettyPrintJSON(materialize('{"a":[-0,1E5,1.50,-1.5e-3,18446744073709551616,-9223372036854775809]}'));
SELECT prettyPrintJSON('[1.]'); -- { serverError BAD_ARGUMENTS }
SELECT prettyPrintJSON('1e309');
SELECT prettyPrintJSON('0e309');
SELECT prettyPrintJSON(materialize('{"e5":[1.5E+400,-2e-500,"1e999"]}'), 2);
SELECT prettyPrintJSON('[1e]'); -- { serverError BAD_ARGUMENTS }
