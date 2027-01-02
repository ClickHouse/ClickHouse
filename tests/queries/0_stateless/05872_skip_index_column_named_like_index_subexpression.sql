-- A column named like a subexpression of a skip index expression is not that subexpression, so a filter on it
-- must not be bound to the index column: `upper(`lower(x)`)` looks like `upper(lower(x))` by name only.

SET use_skip_indexes = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS t_set_nested_name;
CREATE TABLE t_set_nested_name (k UInt64, x String, `lower(x)` String, INDEX s upper(lower(x)) TYPE set(0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_set_nested_name VALUES (1, 'B', 'q'), (2, 'A', 'r');

SELECT 'set';
SELECT x FROM t_set_nested_name WHERE upper(`lower(x)`) = 'R' ORDER BY x;
SELECT x FROM t_set_nested_name WHERE upper(`lower(x)`) = 'R' ORDER BY x SETTINGS use_skip_indexes = 0;
SELECT x FROM t_set_nested_name WHERE upper(`lower(x)`) IN ('R', 'Z') ORDER BY x;
SELECT x FROM t_set_nested_name WHERE NOT (upper(`lower(x)`) != 'R') ORDER BY x;
SELECT x FROM t_set_nested_name WHERE upper(lower(x)) = 'A' ORDER BY x;
DROP TABLE t_set_nested_name;

DROP TABLE IF EXISTS t_tokenbf_nested_name;
CREATE TABLE t_tokenbf_nested_name (k UInt64, x String, `lower(x)` String, INDEX s upper(lower(x)) TYPE tokenbf_v1(512, 2, 0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_tokenbf_nested_name VALUES (1, 'B', 'q'), (2, 'A', 'r');

SELECT 'tokenbf_v1';
SELECT x FROM t_tokenbf_nested_name WHERE upper(`lower(x)`) = 'R' ORDER BY x;
SELECT x FROM t_tokenbf_nested_name WHERE hasToken(upper(`lower(x)`), 'R') ORDER BY x;
SELECT x FROM t_tokenbf_nested_name WHERE upper(lower(x)) = 'A' ORDER BY x;
DROP TABLE t_tokenbf_nested_name;

DROP TABLE IF EXISTS t_ngrambf_nested_name;
CREATE TABLE t_ngrambf_nested_name (k UInt64, x String, `lower(x)` String, INDEX s upper(lower(x)) TYPE ngrambf_v1(1, 512, 2, 0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_ngrambf_nested_name VALUES (1, 'B', 'q'), (2, 'A', 'r');

SELECT 'ngrambf_v1';
SELECT x FROM t_ngrambf_nested_name WHERE upper(`lower(x)`) = 'R' ORDER BY x;
SELECT x FROM t_ngrambf_nested_name WHERE upper(`lower(x)`) LIKE '%R%' ORDER BY x;
SELECT x FROM t_ngrambf_nested_name WHERE upper(lower(x)) = 'A' ORDER BY x;
DROP TABLE t_ngrambf_nested_name;

DROP TABLE IF EXISTS t_text_nested_name;
CREATE TABLE t_text_nested_name (k UInt64, x String, `lower(x)` String, INDEX s upper(lower(x)) TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_text_nested_name VALUES (1, 'B', 'q'), (2, 'A', 'r');

SELECT 'text';
SELECT x FROM t_text_nested_name WHERE hasToken(upper(`lower(x)`), 'R') ORDER BY x;
SELECT x FROM t_text_nested_name WHERE hasToken(upper(`lower(x)`), 'R') ORDER BY x SETTINGS query_plan_direct_read_from_text_index = 1;
SELECT x FROM t_text_nested_name WHERE hasToken(upper(`lower(x)`), 'R') ORDER BY x SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT x FROM t_text_nested_name WHERE hasAnyTokens(upper(`lower(x)`), ['R']) ORDER BY x;
SELECT x FROM t_text_nested_name WHERE hasToken(upper(lower(x)), 'A') ORDER BY x;
DROP TABLE t_text_nested_name;

-- The names of subexpressions with literals, of folded subexpressions and of lambda bodies differ in the
-- optimized index DAG, but a filter names them the same way as the index definition does.
DROP TABLE IF EXISTS t_set_literal_arguments;
CREATE TABLE t_set_literal_arguments (k UInt64, x String, `substring(x, 1, 1)` String, INDEX s upper(substring(x, 1, 1)) TYPE set(0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_set_literal_arguments VALUES (1, 'A', 'r');

SELECT 'literal arguments';
SELECT count() FROM t_set_literal_arguments WHERE upper(`substring(x, 1, 1)`) = 'R';
SELECT count() FROM t_set_literal_arguments WHERE upper(`substring(x, 1, 1)`) = 'R' SETTINGS use_skip_indexes = 0;
SELECT count() FROM t_set_literal_arguments WHERE upper(substring(x, 1, 1)) = 'A';
DROP TABLE t_set_literal_arguments;

SELECT 'folded subexpression';
DROP TABLE IF EXISTS t_folded_name;
CREATE TABLE t_folded_name (k UInt64, x String, `lower('Q')` String, INDEX s concat(x, lower('Q')) TYPE set(0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_folded_name VALUES (1, 'A', 'r');
SELECT count() FROM t_folded_name WHERE concat(x, `lower('Q')`) = 'Ar';
DROP TABLE t_folded_name;

DROP TABLE IF EXISTS t_folded_name_tokenbf;
CREATE TABLE t_folded_name_tokenbf (k UInt64, x String, `lower('Q')` String, INDEX s concat(x, lower('Q')) TYPE tokenbf_v1(512, 2, 0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_folded_name_tokenbf VALUES (1, 'A', 'r');
SELECT count() FROM t_folded_name_tokenbf WHERE concat(x, `lower('Q')`) = 'Ar';
DROP TABLE t_folded_name_tokenbf;

DROP TABLE IF EXISTS t_folded_name_text;
CREATE TABLE t_folded_name_text (k UInt64, x String, `lower('Q')` String, INDEX s concat(x, lower('Q')) TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_folded_name_text VALUES (1, 'A', 'r');
SELECT count() FROM t_folded_name_text WHERE hasToken(concat(x, `lower('Q')`), 'Ar') SETTINGS query_plan_direct_read_from_text_index = 1;
SELECT count() FROM t_folded_name_text WHERE hasToken(concat(x, `lower('Q')`), 'Ar') SETTINGS query_plan_direct_read_from_text_index = 0;
DROP TABLE t_folded_name_text;

SELECT 'lambda body';
DROP TABLE IF EXISTS t_lambda_name;
CREATE TABLE t_lambda_name (k UInt64, a Array(String), `upper(v)` String, INDEX s arrayMap(v -> lower(upper(v)), a) TYPE set(0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_lambda_name VALUES (1, ['A'], 'R');
SELECT count() FROM t_lambda_name WHERE arrayMap(v -> lower(`upper(v)`), a) = ['r'];
SELECT count() FROM t_lambda_name WHERE arrayMap(v -> lower(`upper(v)`), a) = ['r'] SETTINGS use_skip_indexes = 0;
DROP TABLE t_lambda_name;

-- A column named like a literal of the index expression.
SELECT 'literal';
DROP TABLE IF EXISTS t_literal_name;
CREATE TABLE t_literal_name (k UInt64, x String, `'q'` String, INDEX s concat(x, 'q') TYPE set(0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_literal_name VALUES (1, 'A', 'r');
SELECT count() FROM t_literal_name WHERE concat(x, `'q'`) = 'Ar';
DROP TABLE t_literal_name;

DROP TABLE IF EXISTS t_literal_name_tokenbf;
CREATE TABLE t_literal_name_tokenbf (k UInt64, x String, `'q'` String, INDEX s concat(x, 'q') TYPE tokenbf_v1(512, 2, 0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_literal_name_tokenbf VALUES (1, 'A', 'r');
SELECT count() FROM t_literal_name_tokenbf WHERE concat(x, `'q'`) = 'Ar';
DROP TABLE t_literal_name_tokenbf;

DROP TABLE IF EXISTS t_literal_name_text;
CREATE TABLE t_literal_name_text (k UInt64, x String, `'q'` String, INDEX s concat(x, 'q') TYPE text(tokenizer = splitByNonAlpha) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_literal_name_text VALUES (1, 'A', 'r');
SELECT count() FROM t_literal_name_text WHERE hasToken(concat(x, `'q'`), 'Ar') SETTINGS query_plan_direct_read_from_text_index = 1;
SELECT count() FROM t_literal_name_text WHERE hasToken(concat(x, `'q'`), 'Ar') SETTINGS query_plan_direct_read_from_text_index = 0;
DROP TABLE t_literal_name_text;

-- The index both reads the column and computes a subexpression with the same name.
SELECT 'read and computed';
DROP TABLE IF EXISTS t_read_and_computed;
CREATE TABLE t_read_and_computed
(
    k UInt64, x String, `substring(x, 1, 1)` String,
    INDEX s concat(substring(x, 1, 1), `substring(x, 1, 1)`) TYPE set(0) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_read_and_computed VALUES (1, 'A', 'r');
SELECT count() FROM t_read_and_computed WHERE concat(`substring(x, 1, 1)`, `substring(x, 1, 1)`) = 'rr';
SELECT count() FROM t_read_and_computed WHERE concat(substring(x, 1, 1), `substring(x, 1, 1)`) = 'Ar';
DROP TABLE t_read_and_computed;

-- The hyperrectangle pre-check of a `set` index in the scalar mode, with an atom on another index column.
SELECT 'set pre-check';
DROP TABLE IF EXISTS t_set_precheck;
CREATE TABLE t_set_precheck (k UInt64, x String, `lower('Q')` String, INDEX s (k, concat(x, lower('Q'))) TYPE set(0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO t_set_precheck VALUES (1, 'A', 'r');
SELECT count() FROM t_set_precheck WHERE k = 1 AND concat(x, `lower('Q')`) = 'Ar'
SETTINGS analyze_index_match_key_by_structure = 0, secondary_indexes_enable_bulk_filtering = 0, optimize_move_to_prewhere = 0;
SELECT count() FROM t_set_precheck WHERE k = 1 AND concat(x, `lower('Q')`) = 'Ar'
SETTINGS secondary_indexes_enable_bulk_filtering = 0, optimize_move_to_prewhere = 0;
DROP TABLE t_set_precheck;

-- A `text` index matches the normalized index expression too, where `v != ''` becomes `notEmpty(v)`.
SELECT 'normalized expression';
DROP TABLE IF EXISTS t_normalized_name;
CREATE TABLE t_normalized_name
(
    k UInt64, a Array(String), `notEmpty(v)` UInt8,
    INDEX s arrayMap(v -> if(v != '', v, 'empty'), a) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_normalized_name VALUES (1, ['hit'], 0);
SELECT count() FROM t_normalized_name WHERE has(arrayMap(v -> if(`notEmpty(v)`, v, 'empty'), a), 'empty')
SETTINGS query_plan_direct_read_from_text_index = 1;
SELECT count() FROM t_normalized_name WHERE has(arrayMap(v -> if(`notEmpty(v)`, v, 'empty'), a), 'empty')
SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count() FROM t_normalized_name WHERE has(arrayMap(v -> if(`notEmpty(v)`, v, 'empty'), a), 'empty')
SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;
DROP TABLE t_normalized_name;

-- The index reads a column named like a subexpression of its normalized expression, inside a lambda body.
SELECT 'normalized expression read by the index';
DROP TABLE IF EXISTS t_normalized_read;
CREATE TABLE t_normalized_read
(
    k UInt64, a Array(String), `notEmpty(v)` UInt8,
    INDEX s arrayMap(v -> if(v != '', v, toString(`notEmpty(v)`)), a) TYPE text(tokenizer = array) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_normalized_read VALUES (1, ['hit'], 0);
SELECT count() FROM t_normalized_read WHERE has(arrayMap(v -> if(`notEmpty(v)`, v, toString(`notEmpty(v)`)), a), '0')
SETTINGS query_plan_direct_read_from_text_index = 1;
SELECT count() FROM t_normalized_read WHERE has(arrayMap(v -> if(`notEmpty(v)`, v, toString(`notEmpty(v)`)), a), '0')
SETTINGS query_plan_direct_read_from_text_index = 0;
DROP TABLE t_normalized_read;

-- On a collision, a genuine use of the index expression still uses the tokenizer of the index.
SELECT 'tokenizer on collision';
DROP TABLE IF EXISTS t_tokenizer_collision;
CREATE TABLE t_tokenizer_collision
(
    k UInt64, x String, `'q'` String,
    INDEX s concat(x, 'q', `'q'`) TYPE text(tokenizer = splitByString([';'])) GRANULARITY 1
)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_tokenizer_collision VALUES (1, 'FOO', '-bar');
SELECT count() FROM t_tokenizer_collision WHERE hasAnyTokens(concat(x, 'q', `'q'`), ['FOOq-bar'])
SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0, use_query_condition_cache = 0;
SELECT count() FROM t_tokenizer_collision WHERE hasAnyTokens(concat(x, 'q', `'q'`), ['FOOq-bar'])
SETTINGS query_plan_direct_read_from_text_index = 0, use_query_condition_cache = 0;
SELECT count() FROM t_tokenizer_collision WHERE hasAnyTokens(concat(x, 'q', `'q'`), ['FOOq-bar'])
SETTINGS query_plan_direct_read_from_text_index = 1, use_query_condition_cache = 0;
DROP TABLE t_tokenizer_collision;

-- An index on a column with such a name is still used for that column.
SELECT 'index on the column itself';
DROP TABLE IF EXISTS t_index_on_column;
CREATE TABLE t_index_on_column (k UInt64, x String, `lower(x)` String, INDEX s `lower(x)` TYPE set(0) GRANULARITY 1)
ENGINE = MergeTree ORDER BY k SETTINGS index_granularity = 1;
INSERT INTO t_index_on_column VALUES (1, 'B', 'q'), (2, 'A', 'r');
SELECT x FROM t_index_on_column WHERE `lower(x)` = 'r' SETTINGS force_data_skipping_indices = 's';
DROP TABLE t_index_on_column;
