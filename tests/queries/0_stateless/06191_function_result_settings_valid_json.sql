-- Tags: no-fasttest
-- no-fasttest: compares both JSON parsers, and the Fast test build has no rapidjson

-- The parsers of `allow_simdjson` accept another nesting depth and read a too large integer as another type, so a skip index on
-- `isValidJSON` or a key on text cast to `JSON` must not be used by a session that changes it. The full scan runs first: the
-- query condition cache would otherwise give it the granules the query with the index selected.

DROP TABLE IF EXISTS t_valid_json;
DROP TABLE IF EXISTS t_json_cast_parser;
CREATE TABLE t_valid_json (s String, INDEX idx isValidJSON(s) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_valid_json SELECT concat(repeat('[', 2000), '1', repeat(']', 2000));
CREATE TABLE t_json_cast_parser (s String) ENGINE = MergeTree ORDER BY dynamicType(getSubcolumn(CAST(s AS JSON), 'a'))
SETTINGS index_granularity = 1;
INSERT INTO t_json_cast_parser SETTINGS allow_simdjson = 1 VALUES ('{"a":18446744073709551616}'), ('{"a":"x"}');

SET allow_simdjson = 0;
SELECT 'valid json expected', count() FROM t_valid_json WHERE isValidJSON(s) = 1 SETTINGS use_skip_indexes = 0;
SELECT 'valid json', count() FROM t_valid_json WHERE isValidJSON(s) = 1;
SELECT 'json cast expected', count() FROM t_json_cast_parser WHERE dynamicType(getSubcolumn(CAST(s AS JSON), 'a')) = 'Float64'
SETTINGS use_primary_key = 0, use_query_condition_cache = 0;
SELECT 'json cast', count() FROM t_json_cast_parser WHERE dynamicType(getSubcolumn(CAST(s AS JSON), 'a')) = 'Float64'
SETTINGS use_query_condition_cache = 0;

DROP TABLE t_valid_json;
DROP TABLE t_json_cast_parser;

SET allow_simdjson = 1, use_query_condition_cache = 0, optimize_move_to_prewhere = 0;

DROP TABLE IF EXISTS t_tuple_to_json_parser;
DROP TABLE IF EXISTS t_json_comparison_parser;
CREATE TABLE t_tuple_to_json_parser (v Tuple(a UInt128)) ENGINE = MergeTree ORDER BY toString(CAST(v AS JSON).a)
SETTINGS index_granularity = 1;
INSERT INTO t_tuple_to_json_parser VALUES (tuple(18446744073709551616));
CREATE TABLE t_json_comparison_parser (j JSON, INDEX idx 17 + equals(j, '{"a":18446744073709551616}') TYPE minmax GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_json_comparison_parser VALUES ('{"a":1.8446744073709552e19}');

SET allow_simdjson = 0;
SELECT 'tuple to json parser expected', count() FROM t_tuple_to_json_parser WHERE toString(CAST(v AS JSON).a) = '18446744073709552000'
SETTINGS use_primary_key = 0;
SELECT 'tuple to json parser', count() FROM t_tuple_to_json_parser WHERE toString(CAST(v AS JSON).a) = '18446744073709552000';
SELECT 'json comparison parser expected', count() FROM t_json_comparison_parser WHERE 17 + equals(j, '{"a":18446744073709551616}') = 18
SETTINGS use_skip_indexes = 0;
SELECT 'json comparison parser', count() FROM t_json_comparison_parser WHERE 17 + equals(j, '{"a":18446744073709551616}') = 18;

DROP TABLE t_tuple_to_json_parser;
DROP TABLE t_json_comparison_parser;
