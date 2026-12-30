-- A value converted from a JSON type without the source gets the text of its object before the conversion,
-- the same in all conversion routes and for all settings of the query.

SELECT 'skip, optimized';
SELECT CAST(materialize('{"a" : 1, "b" : 2}')::JSON AS JSON(with_source=1, SKIP b)) AS json, json.__source SETTINGS json_use_optimized_type_conversion = 1;
SELECT 'skip, format and parse';
SELECT CAST(materialize('{"a" : 1, "b" : 2}')::JSON AS JSON(with_source=1, SKIP b)) AS json, json.__source SETTINGS json_use_optimized_type_conversion = 0;
SELECT 'skip, accurateCastOrNull';
SELECT accurateCastOrNull(materialize('{"a" : 1, "b" : 2}')::JSON, 'JSON(with_source=1, SKIP b)') AS json, json.__source;

SELECT 'typed paths';
SELECT CAST(materialize('{"a" : 1, "d" : "2020-01-01"}')::JSON(a UInt8, d Date) AS JSON(with_source=1, a String)) AS json, json.__source SETTINGS json_use_optimized_type_conversion = 1;
SELECT CAST(materialize('{"a" : 1, "d" : "2020-01-01"}')::JSON(a UInt8, d Date) AS JSON(with_source=1, a String)) AS json, json.__source SETTINGS json_use_optimized_type_conversion = 0;

SELECT 'settings of the query';
SELECT CAST(materialize('{"a" : "x/y"}')::JSON AS JSON(with_source=1)).__source SETTINGS output_format_json_escape_forward_slashes = 0;
SELECT CAST(materialize('{"a" : "x/y"}')::JSON AS JSON(with_source=1)).__source SETTINGS output_format_json_escape_forward_slashes = 1;
SELECT CAST(materialize('{"a" : "x/y"}')::JSON AS JSON(with_source=1)).__source SETTINGS output_format_json_escape_forward_slashes = 1, json_use_optimized_type_conversion = 0;

SELECT 'the text of a value with the source is kept';
SELECT CAST(materialize('{"a" : 1, "b" : 2}')::JSON(with_source=1) AS JSON(with_source=1, SKIP b)) AS json, json.__source SETTINGS json_use_optimized_type_conversion = 1;
SELECT CAST(materialize('{"a" : 1, "b" : 2}')::JSON(with_source=1) AS JSON(with_source=1, SKIP b)) AS json, json.__source SETTINGS json_use_optimized_type_conversion = 0;

SELECT 'alter';
DROP TABLE IF EXISTS t_json_source_conversion;
CREATE TABLE t_json_source_conversion (id UInt64, json JSON) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_json_source_conversion VALUES (1, '{"a" : 1, "b" : 2}'), (2, '{"a" : "x/y"}');
ALTER TABLE t_json_source_conversion MODIFY COLUMN json JSON(with_source=1, SKIP b) SETTINGS mutations_sync = 2;
SELECT id, json, json.__source FROM t_json_source_conversion ORDER BY id;
DROP TABLE t_json_source_conversion;

SELECT 'field';
SELECT json, json.__source FROM values('json JSON(with_source=1, SKIP b)', ('{"a" : 1, "b" : 2}'::JSON));
SELECT json.__source FROM values('json JSON(with_source=1, SKIP b)', ('{"a" : 1, "d" : "2020-01-01"}'::JSON(d Date)));
