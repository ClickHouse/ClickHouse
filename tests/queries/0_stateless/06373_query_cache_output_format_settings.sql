-- Functions such as `toJSONString` read the `output_format_*` settings.
-- The query cache must not return a result computed under other values of these settings.

DROP VIEW IF EXISTS tab_view;
DROP TABLE IF EXISTS tab;

CREATE TABLE tab (x UInt64, f Float64, d Decimal(18, 4), j JSON) ENGINE = MergeTree ORDER BY x;
INSERT INTO tab VALUES (1, nan, 1.5, '{"a": 1}');
CREATE VIEW tab_view AS SELECT toJSONString(x) AS json FROM tab;

SET use_query_cache = 1;

-- { echoOn }

SELECT toJSONString(x) FROM tab SETTINGS output_format_json_quote_64bit_integers = 1;
SELECT toJSONString(x) FROM tab SETTINGS output_format_json_quote_64bit_integers = 0;

SET output_format_json_quote_64bit_integers = 1;
SELECT toJSONString(x) FROM tab;
SET output_format_json_quote_64bit_integers = 0;
SELECT toJSONString(x) FROM tab;

SELECT countIf(toJSONString(x) = '1') FROM tab SETTINGS output_format_json_quote_64bit_integers = 1;
SELECT countIf(toJSONString(x) = '1') FROM tab SETTINGS output_format_json_quote_64bit_integers = 0;

SELECT toJSONString(f) FROM tab SETTINGS output_format_json_quote_denormals = 1;
SELECT toJSONString(f) FROM tab SETTINGS output_format_json_quote_denormals = 0;

SELECT formatRow('JSONEachRow', x) FROM tab SETTINGS output_format_json_quote_64bit_integers = 1;
SELECT formatRow('JSONEachRow', x) FROM tab SETTINGS output_format_json_quote_64bit_integers = 0;

SELECT hex(formatRow('CSV', x)) FROM tab SETTINGS output_format_csv_crlf_end_of_line = 1;
SELECT hex(formatRow('CSV', x)) FROM tab SETTINGS output_format_csv_crlf_end_of_line = 0;

SELECT toString([d]) FROM tab SETTINGS output_format_decimal_trailing_zeros = 1;
SELECT toString([d]) FROM tab SETTINGS output_format_decimal_trailing_zeros = 0;

SELECT toString(j) FROM tab SETTINGS output_format_json_quote_64bit_integers = 1;
SELECT toString(j) FROM tab SETTINGS output_format_json_quote_64bit_integers = 0;

SELECT json FROM tab_view SETTINGS output_format_json_quote_64bit_integers = 1;
SELECT json FROM tab_view SETTINGS output_format_json_quote_64bit_integers = 0;

SELECT * FROM (SELECT toJSONString(x) FROM tab SETTINGS output_format_json_quote_64bit_integers = 1);
SELECT * FROM (SELECT toJSONString(x) FROM tab SETTINGS output_format_json_quote_64bit_integers = 0);

-- Only the result of the subquery is cached
SELECT * FROM (SELECT toJSONString(x) FROM tab SETTINGS use_query_cache = 1, output_format_json_quote_64bit_integers = 1) SETTINGS use_query_cache = 0;
SELECT * FROM (SELECT toJSONString(x) FROM tab SETTINGS use_query_cache = 1, output_format_json_quote_64bit_integers = 0) SETTINGS use_query_cache = 0;

-- { echoOff }

DROP VIEW tab_view;
DROP TABLE tab;
