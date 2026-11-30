-- Text compared with a `Bool` is parsed with the spellings of `Bool`, and text cast to `JSON` is parsed with the settings of
-- duplicated keys. A key or skip index on such an expression must not be used by a session that changes them. The full scan runs
-- first: the query condition cache would otherwise give it the granules the query with the index selected.

DROP TABLE IF EXISTS t_bool_equals;
DROP TABLE IF EXISTS t_text_equals;
DROP TABLE IF EXISTS t_json_duplicated_key;

CREATE TABLE t_bool_equals (b Bool, INDEX idx equals(b, 'true') TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY tuple()
    SETTINGS index_granularity = 1;
INSERT INTO t_bool_equals SELECT toBool(number > 3) FROM numbers(8);
CREATE TABLE t_text_equals (s String) ENGINE = MergeTree ORDER BY equals(s, 'true') SETTINGS index_granularity = 1;
INSERT INTO t_text_equals SELECT if(number % 2, 'true', 'false') FROM numbers(8);
CREATE TABLE t_json_duplicated_key (s String) ENGINE = MergeTree ORDER BY length(toString(CAST(s AS JSON))) SETTINGS index_granularity = 1;
INSERT INTO t_json_duplicated_key SELECT concat('{"a":', toString(number + 10), ',"a":{"b":42}}') FROM numbers(20);

SET bool_true_representation = 'false', bool_false_representation = 'true';
SELECT 'bool equals expected', count() FROM t_bool_equals WHERE equals(b, 'true') SETTINGS use_skip_indexes = 0;
SELECT 'bool equals', count() FROM t_bool_equals WHERE equals(b, 'true');
-- Text compared with text is not parsed.
SELECT 'text equals uses the index', count() FROM t_text_equals WHERE equals(s, 'true') = 1 SETTINGS force_primary_key = 1;
SET bool_true_representation = 'true', bool_false_representation = 'false';

SET type_json_skip_duplicated_paths = 1, type_json_allow_duplicated_key_with_literal_and_nested_object = 0;
SELECT 'json duplicated key expected', count() FROM t_json_duplicated_key WHERE length(toString(CAST(s AS JSON))) <= 10
SETTINGS use_primary_key = 0;
SELECT 'json duplicated key', count() FROM t_json_duplicated_key WHERE length(toString(CAST(s AS JSON))) <= 10;

DROP TABLE t_bool_equals;
DROP TABLE t_text_equals;
DROP TABLE t_json_duplicated_key;
