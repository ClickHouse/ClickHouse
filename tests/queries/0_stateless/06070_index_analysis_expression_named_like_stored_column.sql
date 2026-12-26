-- a stored column with the name of an expression is not that expression in index analysis

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_named_pk;
CREATE TABLE t_named_pk (s String, `lower(s)` String) ENGINE = MergeTree ORDER BY `lower(s)`;
INSERT INTO t_named_pk VALUES ('HELLO', 'zzz');
SELECT 'primary key', count() FROM t_named_pk WHERE lower(s) = 'hello' SETTINGS analyze_index_match_key_by_structure = 0;
DROP TABLE t_named_pk;

DROP TABLE IF EXISTS t_named_index;
CREATE TABLE t_named_index
(
    s String,
    `lower(s)` String,
    INDEX i_set `lower(s)` TYPE set(0) GRANULARITY 1,
    INDEX i_token `lower(s)` TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX i_text `lower(s)` TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_named_index VALUES ('HELLO', 'zzz');
SELECT 'set', count() FROM t_named_index WHERE lower(s) = 'hello' SETTINGS ignore_data_skipping_indices = 'i_token, i_text';
SELECT 'tokenbf_v1', count() FROM t_named_index WHERE lower(s) = 'hello' SETTINGS ignore_data_skipping_indices = 'i_set, i_text';
SELECT 'text', count() FROM t_named_index WHERE lower(s) = 'hello' SETTINGS ignore_data_skipping_indices = 'i_set, i_token';
DROP TABLE t_named_index;

-- the result of ARRAY JOIN has the name of the column
DROP TABLE IF EXISTS t_named_array_join_index;
CREATE TABLE t_named_array_join_index (ids Array(String), `arrayJoin(ids)` String, INDEX i_text `arrayJoin(ids)` TYPE text(tokenizer = 'array') GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_named_array_join_index SELECT ['hit' || toString(number)], 'miss' || toString(number) FROM numbers(100);
SELECT 'ARRAY JOIN, text, IN', count() FROM t_named_array_join_index ARRAY JOIN ids AS x WHERE x IN ('hit5', 'hit7');
DROP TABLE t_named_array_join_index;

-- a lambda that reads the column and computes the expression
DROP TABLE IF EXISTS t_named_lambda_same_columns;
CREATE TABLE t_named_lambda_same_columns (arr Array(UInt64), `plus(x, 1)` UInt64)
ENGINE = MergeTree PARTITION BY arraySum(arrayMap(x -> `plus(x, 1)` + `plus(x, 1)`, arr)) ORDER BY tuple();
INSERT INTO t_named_lambda_same_columns VALUES ([1], 99);
SELECT 'lambda, the same columns', count() FROM t_named_lambda_same_columns WHERE arraySum(arrayMap(x -> (x + 1) + `plus(x, 1)`, arr)) = 101 SETTINGS analyze_index_match_key_by_structure = 0;
DROP TABLE t_named_lambda_same_columns;

-- the key is still used when a lambda captures a column
DROP TABLE IF EXISTS t_named_capture;
CREATE TABLE t_named_capture (`arr()` Array(UInt64), n UInt64) ENGINE = MergeTree ORDER BY arraySum(arrayMap(x -> x + n, `arr()`)) SETTINGS index_granularity = 1;
INSERT INTO t_named_capture VALUES ([1], 1), ([2], 1);
SELECT 'captured column, primary key', count() FROM t_named_capture WHERE arraySum(arrayMap(x -> x + n, `arr()`)) = 2 SETTINGS force_primary_key = 1, analyze_index_match_key_by_structure = 0;
DROP TABLE t_named_capture;

-- the index is still used: the index and the filter name a constant in different ways
DROP TABLE IF EXISTS t_named_constant;
CREATE TABLE t_named_constant (`s()` String, INDEX i_text concat(`s()`, 'x') TYPE text(tokenizer = 'array'), INDEX i_set concat(`s()`, 'y') TYPE set(10) GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_named_constant VALUES ('Hello World');
SELECT 'constant, text', count() FROM t_named_constant WHERE hasAnyTokens(concat(`s()`, 'x'), ['Hello']);
SELECT 'constant, set', count() FROM t_named_constant WHERE concat(`s()`, 'y') = 'Hello Worldy' SETTINGS force_data_skipping_indices = 'i_set';
DROP TABLE t_named_constant;

-- a name that the condition of a token or text index makes from a node of the filter
DROP TABLE IF EXISTS t_named_map_keys;
CREATE TABLE t_named_map_keys
(
    m Map(String, String),
    `mapKeys(m)` Array(String),
    INDEX i_token `mapKeys(m)` TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX i_text `mapKeys(m)` TYPE text(tokenizer = 'array') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_named_map_keys VALUES (map('key', 'value'), ['wrong']);
SELECT 'map element, tokenbf_v1', count() FROM t_named_map_keys WHERE m['key'] = 'value' SETTINGS ignore_data_skipping_indices = 'i_text';
SELECT 'map element, text', count() FROM t_named_map_keys WHERE m['key'] = 'value' SETTINGS ignore_data_skipping_indices = 'i_token';
DROP TABLE t_named_map_keys;

-- a column with the normalized name of the index expression
DROP TABLE IF EXISTS t_named_normalized;
CREATE TABLE t_named_normalized
(
    arr Array(String),
    `arrayFilter(lambda(tuple(x), notEmpty(x)), arr)` Array(String),
    INDEX i arrayFilter(x -> x != '', arr) TYPE text(tokenizer = 'array') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_named_normalized VALUES (['miss'], ['hit']);
SELECT 'normalized name', count() FROM t_named_normalized WHERE has(`arrayFilter(lambda(tuple(x), notEmpty(x)), arr)`, 'hit');
DROP TABLE t_named_normalized;

-- the direct read from the text index replaces only the function on the column
DROP TABLE IF EXISTS t_named_direct_read;
CREATE TABLE t_named_direct_read (s String, `lower(s)` String, INDEX i_text `lower(s)` TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_named_direct_read VALUES ('HELLO', 'zzz'), ('WORLD', 'hello');
SELECT 'the column and not the expression', groupArray(s) FROM t_named_direct_read WHERE hasToken(`lower(s)`, 'hello') AND NOT hasToken(lower(s), 'hello');
DROP TABLE t_named_direct_read;

-- the index is still used: IN on the other column of a multi-column index
DROP TABLE IF EXISTS t_named_multi_column;
CREATE TABLE t_named_multi_column (`lower(s)` String, t String, INDEX i (`lower(s)`, t) TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_named_multi_column VALUES ('zzz', 'b');
SELECT 'multi-column index, IN', count() FROM t_named_multi_column WHERE t IN ('b', 'c') SETTINGS force_data_skipping_indices = 'i';
DROP TABLE t_named_multi_column;
