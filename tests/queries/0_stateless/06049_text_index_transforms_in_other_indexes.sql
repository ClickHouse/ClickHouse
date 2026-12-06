-- Indexes other than the text index must not drop rows that a text-search function matches with the text index tokenizer, preprocessor and postprocessor.

DROP TABLE IF EXISTS tab_set;
DROP TABLE IF EXISTS tab_set_pre;
DROP TABLE IF EXISTS tab_set_nullable;
DROP TABLE IF EXISTS tab_set_ngrams;
DROP TABLE IF EXISTS tab_tokenbf;
DROP TABLE IF EXISTS tab_ngrambf;
DROP TABLE IF EXISTS tab_sparse_grams;
DROP TABLE IF EXISTS tab_pk;
DROP TABLE IF EXISTS tab_minmax;
DROP TABLE IF EXISTS tab_bloom;
DROP TABLE IF EXISTS tab_json;
DROP TABLE IF EXISTS tab_plain;
DROP TABLE IF EXISTS tab_other;
DROP TABLE IF EXISTS tab_pk_s;
DROP TABLE IF EXISTS tab_fold;
DROP TABLE IF EXISTS tab_fold_or;
DROP TABLE IF EXISTS tab_unmat;

CREATE TABLE tab_set (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s)), INDEX si(s) TYPE set(0) GRANULARITY 1, INDEX mi(id) TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_set VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'set hasToken', count() FROM tab_set WHERE hasToken(s, 'hello');
SELECT 'set hasAnyTokens', count() FROM tab_set WHERE hasAnyTokens(s, 'hello');
SELECT 'set hasAllTokens', count() FROM tab_set WHERE hasAllTokens(s, 'hello world');
SELECT 'set hasPhrase', count() FROM tab_set WHERE hasPhrase(s, 'hello world');
-- The other index is not used for a call the text index transforms; the text index still is.
SELECT 'set forced', count() FROM tab_set WHERE hasToken(s, 'hello') SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'si'; -- { serverError INDEX_NOT_USED }
SELECT 'text index forced', id FROM tab_set WHERE hasToken(s, 'hello') SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'idx';
-- Two useful skip indexes, so this runs in disjunction mode (also correct without the fix).
SELECT 'set or', count() FROM tab_set WHERE hasToken(s, 'hello') OR id = 3 SETTINGS use_skip_indexes_for_disjunctions = 1;

CREATE TABLE tab_set_pre (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', preprocessor = lower(s)), INDEX si(s) TYPE set(0) GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_set_pre VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'set preprocessor', count() FROM tab_set_pre WHERE hasToken(s, 'hello');

CREATE TABLE tab_set_nullable (id UInt64, s Nullable(String), INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s)), INDEX si(s) TYPE set(0) GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_set_nullable VALUES (1, 'xyz'), (2, 'Hello world'), (3, NULL);
SELECT 'set nullable', count() FROM tab_set_nullable WHERE hasToken(s, 'hello');

CREATE TABLE tab_set_ngrams (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = ngrams(3)), INDEX si(s) TYPE set(0) GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_set_ngrams VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'set ngrams tokenizer', count() FROM tab_set_ngrams WHERE hasAnyTokens(s, 'ell');

CREATE TABLE tab_tokenbf (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s)), INDEX bf(s) TYPE tokenbf_v1(512, 3, 0) GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_tokenbf VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'tokenbf_v1', count() FROM tab_tokenbf WHERE hasToken(s, 'hello');

CREATE TABLE tab_ngrambf (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s)), INDEX bf(s) TYPE ngrambf_v1(3, 512, 3, 0) GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_ngrambf VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'ngrambf_v1', count() FROM tab_ngrambf WHERE hasToken(s, 'hello');

CREATE TABLE tab_sparse_grams (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s)), INDEX bf(s) TYPE sparse_grams(3, 10, 512, 3, 0) GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_sparse_grams VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'sparse_grams', count() FROM tab_sparse_grams WHERE hasToken(s, 'hello');

CREATE TABLE tab_pk (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s))) ENGINE = MergeTree ORDER BY (hasAnyTokens(s, 'hello'), id) SETTINGS index_granularity = 1;
INSERT INTO tab_pk VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'primary key', count() FROM tab_pk WHERE hasAnyTokens(s, 'hello');
SELECT 'primary key = 1', id FROM tab_pk WHERE hasAnyTokens(s, 'hello') = 1;

CREATE TABLE tab_minmax (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s)), INDEX mm hasAnyTokens(s, 'hello') TYPE minmax GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_minmax VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'minmax', id FROM tab_minmax WHERE hasAnyTokens(s, 'hello');
SELECT 'minmax = 1', id FROM tab_minmax WHERE hasAnyTokens(s, 'hello') = 1;

CREATE TABLE tab_bloom (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s)), INDEX bf hasAnyTokens(s, 'hello') TYPE bloom_filter GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_bloom VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'bloom_filter', id FROM tab_bloom WHERE hasAnyTokens(s, 'hello');
SELECT 'bloom_filter = 1', id FROM tab_bloom WHERE hasAnyTokens(s, 'hello') = 1;

CREATE TABLE tab_json (id UInt64, j JSON(s String), INDEX idx(JSONAllValues(j)) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(JSONAllValues(j))), INDEX si(j.s) TYPE set(0) GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_json VALUES (1, '{"s":"xyz"}'), (2, '{"s":"Hello world"}'), (3, '{"s":"foo"}');
SELECT 'json path', id FROM tab_json WHERE hasAnyTokens(j.s, 'hello');

-- The arguments of `indexHint` are analyzed by the indexes too.
-- Only the text index prunes rows 1 and 3 here.
SELECT 'set indexHint only', groupArray(id) FROM (SELECT id FROM tab_set WHERE id > 0 AND indexHint(hasToken(s, 'hello')) ORDER BY id);
SELECT 'set indexHint on data read', count() FROM tab_set WHERE hasToken(s, 'hello') AND indexHint(hasToken(s, 'hello')) SETTINGS use_skip_indexes_on_data_read = 1;
SELECT 'set indexHint not on data read', count() FROM tab_set WHERE hasToken(s, 'hello') AND indexHint(hasToken(s, 'hello')) SETTINGS use_skip_indexes_on_data_read = 0;
SELECT 'set nested indexHint', count() FROM tab_set WHERE hasToken(s, 'hello') AND indexHint(indexHint(hasToken(s, 'hello')) AND id > 0);
SELECT 'tokenbf_v1 indexHint', count() FROM tab_tokenbf WHERE hasToken(s, 'hello') AND indexHint(hasToken(s, 'hello'));
SELECT 'ngrambf_v1 indexHint', count() FROM tab_ngrambf WHERE hasToken(s, 'hello') AND indexHint(hasToken(s, 'hello'));
SELECT 'sparse_grams indexHint', count() FROM tab_sparse_grams WHERE hasToken(s, 'hello') AND indexHint(hasToken(s, 'hello'));
SELECT 'indexHint other condition', count() FROM tab_set WHERE hasToken(s, 'hello') AND indexHint(hasToken(s, 'hello') AND id = 2) SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'mi';

-- Other indexes keep pruning when the text index does not change the call, or for the other conditions.
CREATE TABLE tab_plain (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha'), INDEX bf(s) TYPE tokenbf_v1(512, 3, 0) GRANULARITY 1, INDEX si(s) TYPE set(0) GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_plain VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'no transforms', count() FROM tab_plain WHERE hasToken(s, 'Hello') SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'bf';
SELECT 'no transforms tokenized', count() FROM tab_plain WHERE hasAnyTokens(s, 'Hello') SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'si';

CREATE TABLE tab_other (id UInt64, s String, k String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s)), INDEX sk(k) TYPE set(0) GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_other VALUES (1, 'xyz', 'a'), (2, 'Hello world', 'b'), (3, 'foo', 'c');
SELECT 'other column', count() FROM tab_other WHERE k = 'b' AND hasToken(s, 'hello') SETTINGS use_skip_indexes = 1, force_data_skipping_indices = 'sk';

CREATE TABLE tab_pk_s (s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s))) ENGINE = MergeTree ORDER BY s SETTINGS index_granularity = 1;
INSERT INTO tab_pk_s VALUES ('xyz'), ('Hello world'), ('foo');
SELECT 'other condition', count() FROM tab_pk_s WHERE s = 'Hello world' AND hasToken(s, 'hello') SETTINGS use_primary_key = 1, force_primary_key = 1;

-- Partition folding: the text index must not fold a call it transforms, and all indexes must keep one RPN shape.
CREATE TABLE tab_fold (id UInt64, s String, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s))) ENGINE = MergeTree PARTITION BY s ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_fold VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
SELECT 'folding', id FROM tab_fold WHERE hasToken(s, 'hello') AND id > 0 ORDER BY id SETTINGS use_constant_folding_in_index_analysis = 1, use_partition_pruning = 0;

CREATE TABLE tab_fold_or (id UInt64, s String, s2 String, INDEX mm(id) TYPE minmax GRANULARITY 1, INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s)), INDEX idx2(s2) TYPE text(tokenizer = 'splitByNonAlpha')) ENGINE = MergeTree PARTITION BY s ORDER BY tuple() SETTINGS index_granularity = 1;
INSERT INTO tab_fold_or VALUES (1, 'xyz', 'aaa');
SELECT 'folding or', count() FROM tab_fold_or WHERE (hasToken(s, 'hello') AND id = 5) OR id = 1 OR (hasToken(s2, 'bbb') AND id = 7) SETTINGS use_constant_folding_in_index_analysis = 1, use_skip_indexes_on_data_read = 0, use_skip_indexes_for_disjunctions = 1, use_partition_pruning = 0, query_plan_direct_read_from_text_index = 0;

-- A part without the text index: only the hiding protects the call.
CREATE TABLE tab_unmat (id UInt64, s String, INDEX si(s) TYPE set(0) GRANULARITY 1) ENGINE = MergeTree ORDER BY id SETTINGS index_granularity = 1;
INSERT INTO tab_unmat VALUES (1, 'xyz'), (2, 'Hello world'), (3, 'foo');
ALTER TABLE tab_unmat ADD INDEX idx(s) TYPE text(tokenizer = 'splitByNonAlpha', postprocessor = lower(s));
SELECT 'not materialized', id FROM tab_unmat WHERE hasToken(s, 'hello');

DROP TABLE tab_set;
DROP TABLE tab_set_pre;
DROP TABLE tab_set_nullable;
DROP TABLE tab_set_ngrams;
DROP TABLE tab_tokenbf;
DROP TABLE tab_ngrambf;
DROP TABLE tab_sparse_grams;
DROP TABLE tab_pk;
DROP TABLE tab_minmax;
DROP TABLE tab_bloom;
DROP TABLE tab_json;
DROP TABLE tab_plain;
DROP TABLE tab_other;
DROP TABLE tab_pk_s;
DROP TABLE tab_fold;
DROP TABLE tab_fold_or;
DROP TABLE tab_unmat;
