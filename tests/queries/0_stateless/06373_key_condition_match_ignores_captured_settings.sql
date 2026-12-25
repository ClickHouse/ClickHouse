-- The conversion functions capture the format settings, and the key DAG captures the settings of the moment the table is loaded.
-- A changed format setting that the key does not use must not stop the match of the key by structure.

SET analyze_index_match_key_by_structure = 1;

DROP TABLE IF EXISTS t_to_date;
CREATE TABLE t_to_date (d DateTime('UTC')) ENGINE = MergeTree ORDER BY toDate(d) SETTINGS index_granularity = 1;
INSERT INTO t_to_date SELECT toDateTime('2026-01-01', 'UTC') + number * 86400 FROM numbers(10);
SELECT 'toDate', count() FROM t_to_date WHERE toDate(d) = '2026-01-04'
SETTINGS force_primary_key = 1, max_rows_to_read = 3, allow_special_serialization_kinds_in_output_formats = 0;
SELECT 'toDate, another format setting', count() FROM t_to_date WHERE toDate(d) = '2026-01-04'
SETTINGS force_primary_key = 1, max_rows_to_read = 3, output_format_json_quote_64bit_integers = 0;
DROP TABLE t_to_date;

DROP TABLE IF EXISTS t_cast;
CREATE TABLE t_cast (d Dynamic) ENGINE = MergeTree ORDER BY d::String SETTINGS index_granularity = 1;
INSERT INTO t_cast SELECT number FROM numbers(10);
SELECT 'CAST', count() FROM t_cast WHERE d::String = '5'
SETTINGS force_primary_key = 1, max_rows_to_read = 3, allow_special_serialization_kinds_in_output_formats = 0;
DROP TABLE t_cast;
