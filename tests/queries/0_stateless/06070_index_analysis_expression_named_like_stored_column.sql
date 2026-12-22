-- a stored column with the name of an expression is not that expression in index analysis
-- in each table the column `lower(s)` holds 'zzz' and the expression lower(s) is 'hello'

SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_named_pk;
CREATE TABLE t_named_pk (s String, `lower(s)` String) ENGINE = MergeTree ORDER BY `lower(s)`;
INSERT INTO t_named_pk VALUES ('HELLO', 'zzz');
SELECT 'primary key', count() FROM t_named_pk WHERE lower(s) = 'hello';
SELECT 'primary key, the column', count() FROM t_named_pk WHERE `lower(s)` = 'zzz';
SELECT 'primary key, indexHint', count() FROM t_named_pk WHERE indexHint(lower(s) = 'hello');
SELECT 'primary key, nested', count() FROM t_named_pk WHERE length(lower(s)) = 5;
ALTER TABLE t_named_pk DELETE WHERE lower(s) = 'hello' SETTINGS mutations_sync = 2;
SELECT 'mutation', count() FROM t_named_pk;
DROP TABLE t_named_pk;

DROP TABLE IF EXISTS t_named_partition;
CREATE TABLE t_named_partition (s String, `lower(s)` String) ENGINE = MergeTree PARTITION BY `lower(s)` ORDER BY tuple();
INSERT INTO t_named_partition VALUES ('HELLO', 'zzz');
SELECT 'partition key', count() FROM t_named_partition WHERE lower(s) = 'hello';
DROP TABLE t_named_partition;

DROP TABLE IF EXISTS t_named_projection;
CREATE TABLE t_named_projection (s String, `lower(s)` String, PROJECTION p (SELECT * ORDER BY `lower(s)`)) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_named_projection VALUES ('HELLO', 'zzz');
SELECT 'projection key', count() FROM t_named_projection WHERE lower(s) = 'hello';
DROP TABLE t_named_projection;

DROP TABLE IF EXISTS t_named_index;
CREATE TABLE t_named_index
(
    s String,
    `lower(s)` String,
    INDEX i_minmax `lower(s)` TYPE minmax GRANULARITY 1,
    INDEX i_set `lower(s)` TYPE set(0) GRANULARITY 1,
    INDEX i_set_function length(`lower(s)`) TYPE set(0) GRANULARITY 1,
    INDEX i_bloom `lower(s)` TYPE bloom_filter(0.001) GRANULARITY 1,
    INDEX i_token `lower(s)` TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX i_ngram `lower(s)` TYPE ngrambf_v1(3, 256, 2, 0) GRANULARITY 1,
    INDEX i_text `lower(s)` TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_named_index VALUES ('HELLO', 'zzz');
SELECT 'minmax', count() FROM t_named_index WHERE lower(s) = 'hello' SETTINGS ignore_data_skipping_indices = 'i_set, i_set_function, i_bloom, i_token, i_ngram, i_text';
SELECT 'set', count() FROM t_named_index WHERE lower(s) = 'hello' SETTINGS ignore_data_skipping_indices = 'i_minmax, i_set_function, i_bloom, i_token, i_ngram, i_text';
SELECT 'set on a function', count() FROM t_named_index WHERE length(lower(s)) = 5 SETTINGS ignore_data_skipping_indices = 'i_minmax, i_set, i_bloom, i_token, i_ngram, i_text';
SELECT 'bloom_filter', count() FROM t_named_index WHERE lower(s) = 'hello' SETTINGS ignore_data_skipping_indices = 'i_minmax, i_set, i_set_function, i_token, i_ngram, i_text';
SELECT 'tokenbf_v1', count() FROM t_named_index WHERE lower(s) = 'hello' SETTINGS ignore_data_skipping_indices = 'i_minmax, i_set, i_set_function, i_bloom, i_ngram, i_text';
SELECT 'ngrambf_v1', count() FROM t_named_index WHERE lower(s) = 'hello' SETTINGS ignore_data_skipping_indices = 'i_minmax, i_set, i_set_function, i_bloom, i_token, i_text';
SELECT 'text', count() FROM t_named_index WHERE lower(s) = 'hello' SETTINGS ignore_data_skipping_indices = 'i_minmax, i_set, i_set_function, i_bloom, i_token, i_ngram';
SELECT 'text, hasToken', count() FROM t_named_index WHERE hasToken(lower(s), 'hello') SETTINGS ignore_data_skipping_indices = 'i_minmax, i_set, i_set_function, i_bloom, i_token, i_ngram';
SELECT 'all indexes, the column', count() FROM t_named_index WHERE `lower(s)` = 'zzz';
DROP TABLE t_named_index;

-- the expression is in the body of a lambda
DROP TABLE IF EXISTS t_named_lambda;
CREATE TABLE t_named_lambda (arr Array(UInt64), `plus(x, 1)` UInt64)
ENGINE = MergeTree PARTITION BY arraySum(arrayMap(x -> `plus(x, 1)`, arr)) ORDER BY tuple();
INSERT INTO t_named_lambda VALUES ([1], 99);
SELECT 'lambda', count() FROM t_named_lambda WHERE arraySum(arrayMap(x -> x + 1, arr)) = 2;
DROP TABLE t_named_lambda;

-- arrayJoin
DROP TABLE IF EXISTS t_named_array_join;
CREATE TABLE t_named_array_join (ids Array(String), `arrayJoin(ids)` String) ENGINE = MergeTree ORDER BY `arrayJoin(ids)` SETTINGS index_granularity = 1;
INSERT INTO t_named_array_join SELECT ['hit' || toString(number)], 'miss' || toString(number) FROM numbers(100);
SELECT 'ARRAY JOIN', count() FROM t_named_array_join ARRAY JOIN ids AS x WHERE x = 'hit5';
SELECT 'arrayJoin', count() FROM t_named_array_join WHERE arrayJoin(ids) = 'hit5';
DROP TABLE t_named_array_join;

-- arrayJoin and a token or text index on the column
DROP TABLE IF EXISTS t_named_array_join_index;
CREATE TABLE t_named_array_join_index
(
    ids Array(String),
    `arrayJoin(ids)` String,
    INDEX i_token `arrayJoin(ids)` TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX i_text `arrayJoin(ids)` TYPE text(tokenizer = 'array') GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_named_array_join_index SELECT ['hit' || toString(number)], 'miss' || toString(number) FROM numbers(100);
SELECT 'ARRAY JOIN, tokenbf_v1', count() FROM t_named_array_join_index ARRAY JOIN ids AS x WHERE x = 'hit5' SETTINGS ignore_data_skipping_indices = 'i_text';
SELECT 'ARRAY JOIN, text', count() FROM t_named_array_join_index ARRAY JOIN ids AS x WHERE x = 'hit5' SETTINGS ignore_data_skipping_indices = 'i_token';
SELECT 'ARRAY JOIN, text, IN', count() FROM t_named_array_join_index ARRAY JOIN ids AS x WHERE x IN ('hit5', 'hit7') SETTINGS ignore_data_skipping_indices = 'i_token';
SELECT 'the column, text', count() FROM t_named_array_join_index WHERE `arrayJoin(ids)` = 'miss5';
DROP TABLE t_named_array_join_index;

-- a lambda that reads the column and computes the expression
DROP TABLE IF EXISTS t_named_lambda_same_columns;
CREATE TABLE t_named_lambda_same_columns (arr Array(UInt64), `plus(x, 1)` UInt64)
ENGINE = MergeTree PARTITION BY arraySum(arrayMap(x -> `plus(x, 1)` + `plus(x, 1)`, arr)) ORDER BY tuple();
INSERT INTO t_named_lambda_same_columns VALUES ([1], 99);
SELECT 'lambda, the same columns', count() FROM t_named_lambda_same_columns WHERE arraySum(arrayMap(x -> (x + 1) + `plus(x, 1)`, arr)) = 101;
DROP TABLE t_named_lambda_same_columns;

-- a lambda that captures no columns is a constant in the filter, and the key is that same expression
DROP TABLE IF EXISTS t_named_constant_lambda;
CREATE TABLE t_named_constant_lambda (`arr(x)` Array(UInt64)) ENGINE = MergeTree ORDER BY arraySum(arrayMap(x -> x + 1, `arr(x)`)) SETTINGS index_granularity = 1;
INSERT INTO t_named_constant_lambda VALUES ([1]), ([2]);
SELECT 'constant lambda, primary key', count() FROM t_named_constant_lambda WHERE arraySum(arrayMap(x -> x + 1, `arr(x)`)) = 2 SETTINGS force_primary_key = 1;
DROP TABLE t_named_constant_lambda;

-- the same for a text index: without the index the function uses its default tokenizer, not the one of the index
DROP TABLE IF EXISTS t_named_constant_lambda_text;
CREATE TABLE t_named_constant_lambda_text (`arr()` Array(String), INDEX i_text arrayMap(x -> x, `arr()`) TYPE text(tokenizer = 'array')) ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_named_constant_lambda_text VALUES (['Hello World']);
SELECT 'constant lambda, text', count() FROM t_named_constant_lambda_text WHERE hasAnyTokens(arrayMap(x -> x, `arr()`), ['Hello']);
DROP TABLE t_named_constant_lambda_text;

-- a lambda that captures a column: its body names the column by another name in the filter
DROP TABLE IF EXISTS t_named_capture;
CREATE TABLE t_named_capture (`arr()` Array(UInt64), n UInt64) ENGINE = MergeTree ORDER BY arraySum(arrayMap(x -> x + n, `arr()`)) SETTINGS index_granularity = 1;
INSERT INTO t_named_capture VALUES ([1], 1), ([2], 1);
SELECT 'captured column, primary key', count() FROM t_named_capture WHERE arraySum(arrayMap(x -> x + n, `arr()`)) = 2 SETTINGS force_primary_key = 1;
DROP TABLE t_named_capture;

-- the key computes the expression in the lambda and the filter reads the column
DROP TABLE IF EXISTS t_named_lambda_key_computes;
CREATE TABLE t_named_lambda_key_computes (arr Array(UInt64), `plus(x, 1)` UInt64)
ENGINE = MergeTree PARTITION BY arraySum(arrayMap(x -> (x + 1) + `plus(x, 1)`, arr)) ORDER BY tuple();
INSERT INTO t_named_lambda_key_computes VALUES ([1], 99);
SELECT 'lambda, the key computes the expression', count() FROM t_named_lambda_key_computes WHERE arraySum(arrayMap(x -> `plus(x, 1)` + `plus(x, 1)`, arr)) = 198;
DROP TABLE t_named_lambda_key_computes;

-- an index expression with a constant, which the index and the filter name in different ways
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
SELECT 'map element and the column', count() FROM t_named_map_keys WHERE m['key'] = 'value' AND `mapKeys(m)` = ['wrong'];
DROP TABLE t_named_map_keys;

DROP TABLE IF EXISTS t_named_lower;
CREATE TABLE t_named_lower
(
    s String,
    `lower(s)` String,
    INDEX i_token `lower(s)` TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1,
    INDEX i_both (s, `lower(s)`) TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_named_lower VALUES ('HELLO', 'wrong');
SELECT 'hasTokenCaseInsensitive', count() FROM t_named_lower WHERE hasTokenCaseInsensitive(s, 'hello');
SELECT 'hasTokenCaseInsensitive and the column', count() FROM t_named_lower WHERE hasTokenCaseInsensitive(s, 'hello') AND `lower(s)` != '';
DROP TABLE t_named_lower;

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
SELECT 'normalized name, the expression', count() FROM t_named_normalized WHERE has(arrayFilter(x -> x != '', arr), 'miss');
DROP TABLE t_named_normalized;

-- the column and the expression in one filter: the direct read from the text index replaces only the function on the column
DROP TABLE IF EXISTS t_named_direct_read;
CREATE TABLE t_named_direct_read (s String, `lower(s)` String, INDEX i_text `lower(s)` TYPE text(tokenizer = 'splitByNonAlpha') GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_named_direct_read VALUES ('HELLO', 'zzz'), ('WORLD', 'hello');
SELECT 'the column and not the expression', groupArray(s) FROM t_named_direct_read WHERE hasToken(`lower(s)`, 'hello') AND NOT hasToken(lower(s), 'hello');
SELECT 'the expression and the column', groupArray(s) FROM t_named_direct_read WHERE hasToken(lower(s), 'hello') AND hasToken(`lower(s)`, 'zzz');
DROP TABLE t_named_direct_read;

-- a multi-column index serves a filter on one of its columns
DROP TABLE IF EXISTS t_named_multi_column;
CREATE TABLE t_named_multi_column (`lower(s)` String, t String, INDEX i (`lower(s)`, t) TYPE tokenbf_v1(256, 2, 0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple();
INSERT INTO t_named_multi_column VALUES ('zzz', 'b');
SELECT 'multi-column index, the column', count() FROM t_named_multi_column WHERE `lower(s)` = 'zzz' SETTINGS force_data_skipping_indices = 'i';
SELECT 'multi-column index, the other column', count() FROM t_named_multi_column WHERE t = 'b' SETTINGS force_data_skipping_indices = 'i';
SELECT 'multi-column index, both columns', count() FROM t_named_multi_column WHERE `lower(s)` = 'zzz' AND t = 'b' SETTINGS force_data_skipping_indices = 'i';
SELECT 'multi-column index, IN', count() FROM t_named_multi_column WHERE t IN ('b', 'c') SETTINGS force_data_skipping_indices = 'i';
DROP TABLE t_named_multi_column;
