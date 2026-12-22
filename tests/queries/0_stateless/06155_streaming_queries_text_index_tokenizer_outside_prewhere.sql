-- Tags: no-parallel-replicas

-- Text-search functions over a STREAM read use the tokenizer, preprocessor and postprocessor of the text index,
-- like over a plain read: in the SELECT list, in an aggregate argument, and in a WHERE that is not moved to PREWHERE.
-- Every case prints the plain read first, then the stream read.

SET enable_streaming_queries = 1;
SET enable_full_text_index = 1;

DROP TABLE IF EXISTS tab_a;
DROP TABLE IF EXISTS tab_b;
DROP TABLE IF EXISTS tab_c;

SELECT 'array tokenizer';

CREATE TABLE tab_a
(
    id UInt64,
    tags Array(String),
    INDEX idx_tags tags TYPE text(tokenizer = array)
)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO tab_a SELECT number, if(number < 47, ['make-payment-check'], ['common:a']) FROM numbers(1000);

SELECT '-- aggregate argument';
SELECT countIf(hasAnyTokens(tags, ['make-payment-check'])), countIf(hasAllTokens(tags, ['make-payment-check'])) FROM tab_a;
SELECT countIf(hasAnyTokens(tags, ['make-payment-check'])), countIf(hasAllTokens(tags, ['make-payment-check'])) FROM tab_a STREAM BOUNDED;

SELECT '-- SELECT-list column filtered above';
SELECT count() FROM (SELECT hasAnyTokens(tags, ['make-payment-check']) AS h FROM tab_a) WHERE h;
SELECT count() FROM (SELECT hasAnyTokens(tags, ['make-payment-check']) AS h FROM tab_a STREAM BOUNDED) WHERE h;

SELECT '-- WHERE, PREWHERE disabled';
SELECT count() FROM tab_a WHERE hasAnyTokens(tags, ['make-payment-check']) SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;
SELECT count() FROM tab_a STREAM BOUNDED WHERE hasAnyTokens(tags, ['make-payment-check']) SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;

SELECT '-- WHERE, PREWHERE enabled';
SELECT uniqExact(id) FROM (SELECT id FROM tab_a WHERE hasAnyTokens(tags, ['make-payment-check'])) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT uniqExact(id) FROM (SELECT id FROM tab_a STREAM BOUNDED WHERE hasAnyTokens(tags, ['make-payment-check'])) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- explicit PREWHERE';
SELECT count() FROM tab_a PREWHERE hasAnyTokens(tags, ['make-payment-check']);
SELECT count() FROM tab_a STREAM BOUNDED PREWHERE hasAnyTokens(tags, ['make-payment-check']);

SELECT '-- with a cursor: subquery count and countIf';
SELECT count() FROM (SELECT id FROM tab_a WHERE hasAllTokens(tags, ['make-payment-check']));
SELECT count() FROM (SELECT id FROM tab_a STREAM BOUNDED CURSOR {'all': {'block_number': 0}} WHERE hasAllTokens(tags, ['make-payment-check']));
SELECT countIf(hasAllTokens(tags, ['make-payment-check'])) FROM tab_a;
SELECT countIf(hasAllTokens(tags, ['make-payment-check'])) FROM tab_a STREAM BOUNDED CURSOR {'all': {'block_number': 0}};

SELECT '-- EXPLAIN: the stream read gets the tokenizer of the index';
SELECT count() > 0 FROM (
    EXPLAIN actions = 1
    SELECT hasAnyTokens(tags, ['make-payment-check']) FROM tab_a STREAM BOUNDED
) WHERE explain ILIKE '%StreamFromMergeTree%';
SELECT count() > 0 FROM (
    EXPLAIN actions = 1
    SELECT hasAnyTokens(tags, ['make-payment-check']) FROM tab_a STREAM BOUNDED
) WHERE explain ILIKE '%hasAnyTokens(%''array'')%';

DROP TABLE tab_a;

SELECT 'preprocessor';

CREATE TABLE tab_b
(
    id UInt64,
    s String,
    INDEX idx_s s TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(s))
)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO tab_b SELECT number, if(number < 10, 'Hello World', 'foo bar') FROM numbers(1000);

SELECT '-- aggregate argument';
SELECT countIf(hasAnyTokens(s, 'hello')), countIf(hasAllTokens(s, 'hello world')), countIf(hasPhrase(s, 'hello world')) FROM tab_b;
SELECT countIf(hasAnyTokens(s, 'hello')), countIf(hasAllTokens(s, 'hello world')), countIf(hasPhrase(s, 'hello world')) FROM tab_b STREAM BOUNDED;

SELECT '-- WHERE, PREWHERE disabled';
SELECT count() FROM tab_b WHERE hasAnyTokens(s, 'hello') SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;
SELECT count() FROM tab_b STREAM BOUNDED WHERE hasAnyTokens(s, 'hello') SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;

SELECT '-- WHERE, PREWHERE enabled';
SELECT uniqExact(id) FROM (SELECT id FROM tab_b WHERE hasAnyTokens(s, 'hello')) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT uniqExact(id) FROM (SELECT id FROM tab_b STREAM BOUNDED WHERE hasAnyTokens(s, 'hello')) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- WHERE, PREWHERE enabled: the read round uses the text index';
SELECT uniqExact(id) FROM (SELECT id FROM tab_b WHERE hasAnyTokens(s, 'hello')) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, force_data_skipping_indices = 'idx_s';
SELECT uniqExact(id) FROM (SELECT id FROM tab_b STREAM BOUNDED WHERE hasAnyTokens(s, 'hello')) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, force_data_skipping_indices = 'idx_s';

DROP TABLE tab_b;

SELECT 'postprocessor';

CREATE TABLE tab_c
(
    id UInt64,
    s String,
    INDEX idx_s s TYPE text(tokenizer = splitByNonAlpha, postprocessor = lower(s))
)
ENGINE = MergeTree ORDER BY id
SETTINGS enable_block_number_column = 1, enable_block_offset_column = 1;

INSERT INTO tab_c SELECT number, if(number < 10, 'Hello', 'World') FROM numbers(1000);

SELECT '-- aggregate argument';
SELECT countIf(hasToken(s, 'HELLO')), countIf(hasAnyTokens(s, ['HELLO'])) FROM tab_c;
SELECT countIf(hasToken(s, 'HELLO')), countIf(hasAnyTokens(s, ['HELLO'])) FROM tab_c STREAM BOUNDED;

SELECT '-- WHERE, PREWHERE disabled';
SELECT count() FROM tab_c WHERE hasToken(s, 'HELLO') SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;
SELECT count() FROM tab_c STREAM BOUNDED WHERE hasToken(s, 'HELLO') SETTINGS optimize_move_to_prewhere = 0, query_plan_optimize_prewhere = 0;

SELECT '-- WHERE, PREWHERE enabled';
SELECT uniqExact(id) FROM (SELECT id FROM tab_c WHERE hasToken(s, 'HELLO')) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;
SELECT uniqExact(id) FROM (SELECT id FROM tab_c STREAM BOUNDED WHERE hasToken(s, 'HELLO')) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1;

SELECT '-- WHERE, PREWHERE enabled: the read round uses the text index';
SELECT uniqExact(id) FROM (SELECT id FROM tab_c WHERE hasToken(s, 'HELLO')) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, force_data_skipping_indices = 'idx_s';
SELECT uniqExact(id) FROM (SELECT id FROM tab_c STREAM BOUNDED WHERE hasToken(s, 'HELLO')) SETTINGS optimize_move_to_prewhere = 1, query_plan_optimize_prewhere = 1, use_skip_indexes = 1, use_skip_indexes_on_data_read = 0, use_query_condition_cache = 0, force_data_skipping_indices = 'idx_s';

DROP TABLE tab_c;
