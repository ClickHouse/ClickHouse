-- A predicate that a text index does not answer in a part runs later in PREWHERE than in the other parts,
-- but not after a condition that may throw for the rows which the predicate rejects.

SET use_skip_indexes = 1;
SET max_rows_to_read = 0; -- the limit disables `use_skip_indexes_on_data_read`
SET query_plan_direct_read_from_text_index = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
-- Abandon the dictionary scan on the first token with a non-embedded posting list.
SET text_index_like_max_postings_to_read = 0;
SET use_text_index_pattern_bypass_cache = 0;
SET use_query_condition_cache = 0;
SET enable_multiple_prewhere_read_steps = 1;
SET optimize_move_to_prewhere = 1;
SET optimize_move_to_prewhere_respect_short_circuit = 1;
SET short_circuit_function_evaluation = 'enable';

DROP TABLE IF EXISTS tab;
DROP TABLE IF EXISTS tab_preprocessor;
DROP TABLE IF EXISTS tab_expression;
DROP TABLE IF EXISTS tab_order;

CREATE TABLE tab (id UInt64, k UInt8, d UInt8, s String)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 64, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

SYSTEM STOP MERGES tab;

-- `d = 0` exactly in the rows without `ab`. Each token has 100 rows or more, so its posting list is not embedded.
INSERT INTO tab SELECT number, number % 5, number % 3 != 0, if(number % 3 = 0, 'xy', 'ab') FROM numbers(1000);
ALTER TABLE tab ADD INDEX idx(s) TYPE text(tokenizer = splitByNonAlpha);
INSERT INTO tab SELECT number + 1000, number % 5, number % 3 != 0, if(number % 3 = 0, 'xy', 'ab') FROM numbers(1000);

SELECT 'token';
SELECT count() FROM tab WHERE hasToken(s, 'ab') AND k != 7 AND intDiv(10, d) > 0 SETTINGS use_skip_indexes_on_data_read = 0;
SELECT count() FROM tab WHERE hasToken(s, 'ab') AND k != 7 AND intDiv(10, d) > 0 SETTINGS use_skip_indexes_on_data_read = 1;
SELECT count() FROM tab WHERE hasToken(s, 'ab') AND k != 7 AND intDiv(10, d) > 0 SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count() FROM tab PREWHERE hasToken(s, 'ab') AND k != 7 AND intDiv(10, d) > 0 SETTINGS use_skip_indexes_on_data_read = 0;
SELECT count() FROM tab PREWHERE hasToken(s, 'ab') AND k != 7 AND intDiv(10, d) > 0 SETTINGS use_skip_indexes_on_data_read = 1;
SELECT count() FROM tab PREWHERE hasToken(s, 'ab') AND k != 7 AND intDiv(10, d) > 0 SETTINGS query_plan_direct_read_from_text_index = 0;

SELECT 'pattern';
SELECT count() FROM tab WHERE s LIKE '%ab%' AND k != 7 AND intDiv(10, d) > 0 SETTINGS use_skip_indexes_on_data_read = 0, text_index_like_min_pattern_length = 1;
SELECT count() FROM tab WHERE s LIKE '%ab%' AND k != 7 AND intDiv(10, d) > 0 SETTINGS use_skip_indexes_on_data_read = 1, text_index_like_min_pattern_length = 1;
SELECT count() FROM tab WHERE s LIKE '%ab%' AND k != 7 AND intDiv(10, d) > 0 SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count() FROM tab PREWHERE s LIKE '%ab%' AND k != 7 AND intDiv(10, d) > 0 SETTINGS use_skip_indexes_on_data_read = 0, text_index_like_min_pattern_length = 1;
SELECT count() FROM tab PREWHERE s LIKE '%ab%' AND k != 7 AND intDiv(10, d) > 0 SETTINGS use_skip_indexes_on_data_read = 1, text_index_like_min_pattern_length = 1;
SELECT count() FROM tab PREWHERE s LIKE '%ab%' AND k != 7 AND intDiv(10, d) > 0 SETTINGS query_plan_direct_read_from_text_index = 0;

-- The preprocessor of `idx_num` throws for the rows that `hasToken(s, 'keep')` rejects. `num` is much smaller than `s`.
CREATE TABLE tab_preprocessor (id UInt64, s String, num String)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 64, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

SYSTEM STOP MERGES tab_preprocessor;

INSERT INTO tab_preprocessor SELECT number, concat(if(number % 2 = 0, 'keep ', 'drop '), hex(sipHash128(number))), if(number % 2 = 0, '1', 'bad') FROM numbers(1000);
ALTER TABLE tab_preprocessor ADD INDEX idx_s(s) TYPE text(tokenizer = splitByNonAlpha);
INSERT INTO tab_preprocessor SELECT number + 1000, concat('keep ', hex(sipHash128(number))), '1' FROM numbers(1000);
ALTER TABLE tab_preprocessor ADD INDEX idx_num(num) TYPE text(tokenizer = splitByNonAlpha, preprocessor = toString(toUInt64(num)));

SELECT 'preprocessor of an index that no part has';
SELECT count() FROM tab_preprocessor WHERE hasToken(s, 'keep') AND hasToken(num, '1') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT count() FROM tab_preprocessor WHERE hasToken(s, 'keep') AND hasToken(num, '1') SETTINGS use_skip_indexes_on_data_read = 1;
SELECT count() FROM tab_preprocessor WHERE hasToken(s, 'keep') AND hasToken(num, '1') SETTINGS query_plan_direct_read_from_text_index = 0;

INSERT INTO tab_preprocessor SELECT number + 2000, concat('keep ', hex(sipHash128(number))), '1' FROM numbers(1000);

SELECT 'preprocessor of an index that one part has';
SELECT count() FROM tab_preprocessor WHERE hasToken(s, 'keep') AND hasToken(num, '1') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT count() FROM tab_preprocessor WHERE hasToken(s, 'keep') AND hasToken(num, '1') SETTINGS use_skip_indexes_on_data_read = 1;
SELECT count() FROM tab_preprocessor WHERE hasToken(s, 'keep') AND hasToken(num, '1') SETTINGS query_plan_direct_read_from_text_index = 0;
SELECT count() FROM tab_preprocessor WHERE s LIKE 'keep%' AND hasToken(num, '1') SETTINGS use_skip_indexes_on_data_read = 0;
SELECT count() FROM tab_preprocessor WHERE s LIKE 'keep%' AND hasToken(num, '1') SETTINGS use_skip_indexes_on_data_read = 1;
SELECT count() FROM tab_preprocessor WHERE s LIKE 'keep%' AND hasToken(num, '1') SETTINGS query_plan_direct_read_from_text_index = 0;

-- `idx_b` answers `hasToken(b, '1')` in both parts, but the division by it throws for the rows that `hasToken(a, 'keep')` rejects.
-- The last condition reads a column of the table as well, so the index does not skip the rows with a zero divisor.
CREATE TABLE tab_expression (id UInt64, a String, b String, INDEX idx_b(b) TYPE text(tokenizer = splitByNonAlpha))
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 64, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

SYSTEM STOP MERGES tab_expression;

INSERT INTO tab_expression SELECT number, concat(if(number % 2 = 0, 'keep ', 'drop '), hex(sipHash128(number))), if(number % 2 = 0, '1', '0') FROM numbers(1000);
ALTER TABLE tab_expression ADD INDEX idx_a(a) TYPE text(tokenizer = splitByNonAlpha);
INSERT INTO tab_expression SELECT number + 1000, concat('keep ', hex(sipHash128(number))), '1' FROM numbers(1000);

SELECT 'expression over the result of another index';
SELECT count() FROM tab_expression WHERE hasToken(a, 'keep') AND intDiv(1, hasToken(b, '1')) > 0 AND (hasToken(b, '1') OR id % 3 = 1) SETTINGS use_skip_indexes_on_data_read = 0;
SELECT count() FROM tab_expression WHERE hasToken(a, 'keep') AND intDiv(1, hasToken(b, '1')) > 0 AND (hasToken(b, '1') OR id % 3 = 1) SETTINGS use_skip_indexes_on_data_read = 1;
SELECT count() FROM tab_expression WHERE hasToken(a, 'keep') AND intDiv(1, hasToken(b, '1')) > 0 AND (hasToken(b, '1') OR id % 3 = 1) SETTINGS query_plan_direct_read_from_text_index = 0;

-- The query has one order of the conditions for the parts with the indexes, where the predicates are answered by them.
-- Only a preprocessor that can throw has to run after the conditions written before it.
CREATE TABLE tab_order
(
    id UInt64,
    k UInt8,
    s String,
    num String,
    INDEX idx_s(s) TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(s)),
    INDEX idx_num(num) TYPE text(tokenizer = splitByNonAlpha, preprocessor = toString(toUInt64(num)))
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 64, min_bytes_for_wide_part = 0, add_minmax_index_for_numeric_columns = 0;

INSERT INTO tab_order SELECT number, number % 5, 'Keep', '1' FROM numbers(1000);

SELECT 'order of conditions in the parts with an index';
SELECT extract(explain, 'Prewhere filter column: and\\((__text_index_idx_[a-z]+|equals)')
FROM (EXPLAIN actions = 1, pretty = 0, compact = 0 SELECT count() FROM tab_order WHERE k = 1 AND hasToken(s, 'keep')) WHERE explain LIKE '%Prewhere filter column%'
SETTINGS use_statistics = 0, enable_parallel_replicas = 0;
SELECT extract(explain, 'Prewhere filter column: and\\((__text_index_idx_[a-z]+|equals)')
FROM (EXPLAIN actions = 1, pretty = 0, compact = 0 SELECT count() FROM tab_order WHERE k = 1 AND hasToken(num, '1')) WHERE explain LIKE '%Prewhere filter column%'
SETTINGS use_statistics = 0, enable_parallel_replicas = 0;

DROP TABLE tab;
DROP TABLE tab_order;
DROP TABLE tab_preprocessor;
DROP TABLE tab_expression;
