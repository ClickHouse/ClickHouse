-- a stored column with the name of an expression is not that expression in index analysis

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_named;
CREATE TABLE t_named
(
    s String, `lower(s)` String, t String,
    INDEX i_set `lower(s)` TYPE set(0) GRANULARITY 1,
    INDEX i_token (`lower(s)`, t) TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX i_text `lower(s)` TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY `lower(s)` SETTINGS index_granularity = 1;
INSERT INTO t_named VALUES ('HELLO', 'zzz', 'b'), ('WORLD', 'hello', 'c');
SELECT 'primary key', count() FROM t_named WHERE lower(s) = 'hello' SETTINGS use_skip_indexes = 0, analyze_index_match_key_by_structure = 0;
SELECT 'set', count() FROM t_named WHERE lower(s) = 'hello' SETTINGS ignore_data_skipping_indices = 'i_token, i_text';
SELECT 'tokenbf_v1', count() FROM t_named WHERE lower(s) = 'hello' SETTINGS ignore_data_skipping_indices = 'i_set, i_text';
SELECT 'text', count() FROM t_named WHERE lower(s) = 'hello' SETTINGS ignore_data_skipping_indices = 'i_set, i_token';
SELECT 'text, direct read', groupArray(s) FROM t_named WHERE hasToken(`lower(s)`, 'hello') AND NOT hasToken(lower(s), 'hello');
SELECT 'the index is still used', count() FROM t_named WHERE t IN ('b', 'x') SETTINGS force_data_skipping_indices = 'i_token';
DROP TABLE t_named;

-- a token or text index makes the name mapKeys(m) from m['key']
DROP TABLE IF EXISTS t_named_map_keys;
CREATE TABLE t_named_map_keys
(
    m Map(String, String), `mapKeys(m)` Array(String),
    INDEX i_token `mapKeys(m)` TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX i_text `mapKeys(m)` TYPE text(tokenizer = 'array') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_named_map_keys VALUES (map('key', 'value'), ['wrong']);
SELECT 'map element, tokenbf_v1', count() FROM t_named_map_keys WHERE m['key'] = 'value' SETTINGS ignore_data_skipping_indices = 'i_text';
SELECT 'map element, text', count() FROM t_named_map_keys WHERE m['key'] = 'value' SETTINGS ignore_data_skipping_indices = 'i_token';
DROP TABLE t_named_map_keys;

-- the result of ARRAY JOIN has the name of the column
DROP TABLE IF EXISTS t_named_array_join;
CREATE TABLE t_named_array_join (ids Array(String), `arrayJoin(ids)` String, INDEX i_text `arrayJoin(ids)` TYPE text(tokenizer = 'array') GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_named_array_join VALUES (['hit'], 'miss');
SELECT 'ARRAY JOIN', count() FROM t_named_array_join ARRAY JOIN ids AS x WHERE x IN ('hit', 'other');
DROP TABLE t_named_array_join;

-- a lambda that reads the column and computes the expression
DROP TABLE IF EXISTS t_named_lambda;
CREATE TABLE t_named_lambda (arr Array(UInt64), `plus(x, 1)` UInt64)
ENGINE = MergeTree PARTITION BY arraySum(arrayMap(x -> `plus(x, 1)` + `plus(x, 1)`, arr)) ORDER BY tuple();
INSERT INTO t_named_lambda VALUES ([1], 99);
SELECT 'lambda', count() FROM t_named_lambda WHERE arraySum(arrayMap(x -> (x + 1) + `plus(x, 1)`, arr)) = 101 SETTINGS analyze_index_match_key_by_structure = 0;
DROP TABLE t_named_lambda;

-- the column is also a source column of the key, after the key column with its name
DROP TABLE IF EXISTS t_named_source;
CREATE TABLE t_named_source (x UInt64, `plus(x, 1)` UInt64)
ENGINE = MergeTree PARTITION BY (x + 1, toString(`plus(x, 1)`)) ORDER BY tuple();
INSERT INTO t_named_source VALUES (1, 950);
SELECT 'source column', count() FROM t_named_source WHERE `plus(x, 1)` = 950;
SELECT 'source column, by name', count() FROM t_named_source WHERE `plus(x, 1)` = 950 SETTINGS analyze_index_match_key_by_structure = 0;
DROP TABLE t_named_source;
