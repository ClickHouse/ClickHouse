-- Tags: no-parallel-replicas
-- `hasAnyTokenRegexp` applies a case-mapping preprocessor of the index to its input but never to its regular expressions,
-- since case mapping changes their meaning (`lower('\D')` is `\d`). The result equals the oracle with the index read or not.

SET enable_analyzer = 1;
SET use_skip_indexes = 1;
SET use_skip_indexes_on_data_read = 1;
SET query_plan_direct_read_from_text_index = 1;
SET use_text_index_like_evaluation_by_dictionary_scan = 1;
SET use_query_condition_cache = 0;

DROP TABLE IF EXISTS tab_lower;
DROP TABLE IF EXISTS tab_upper;

CREATE TABLE tab_lower
(
    id UInt32,
    msg String,
    INDEX idx(msg) TYPE text(tokenizer = splitByNonAlpha, preprocessor = lower(msg)) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 2, index_granularity_bytes = '10Mi';

CREATE TABLE tab_upper
(
    id UInt32,
    msg String,
    INDEX idx(msg) TYPE text(tokenizer = splitByNonAlpha, preprocessor = upper(msg)) GRANULARITY 1
)
ENGINE = MergeTree
ORDER BY id
SETTINGS index_granularity = 2, index_granularity_bytes = '10Mi';

INSERT INTO tab_lower VALUES (0, 'Charged'), (1, 'charged'), (2, 'CHARGE'), (3, '12345'), (4, 'XYZ 99'), (5, 'abc'), (6, 'Mixed123'), (7, '7');
INSERT INTO tab_upper SELECT * FROM tab_lower;

SELECT 'lower', '\\D+', 'oracle', count() FROM tab_lower WHERE arrayExists(t -> match(t, '\\D+'), tokens(lower(msg), 'splitByNonAlpha'));
SELECT 'lower', '\\D+', 'skip 1 direct 1', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '\\D+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'lower', '\\D+', 'skip 1 direct 0', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '\\D+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'lower', '\\D+', 'skip 0 direct 1', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '\\D+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 1;
SELECT 'lower', '\\D+', 'skip 0 direct 0', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '\\D+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;
SELECT 'lower', '\\d+', 'oracle', count() FROM tab_lower WHERE arrayExists(t -> match(t, '\\d+'), tokens(lower(msg), 'splitByNonAlpha'));
SELECT 'lower', '\\d+', 'skip 1 direct 1', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '\\d+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'lower', '\\d+', 'skip 1 direct 0', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '\\d+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'lower', '\\d+', 'skip 0 direct 1', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '\\d+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 1;
SELECT 'lower', '\\d+', 'skip 0 direct 0', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '\\d+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;
SELECT 'lower', '[A-Z]+', 'oracle', count() FROM tab_lower WHERE arrayExists(t -> match(t, '[A-Z]+'), tokens(lower(msg), 'splitByNonAlpha'));
SELECT 'lower', '[A-Z]+', 'skip 1 direct 1', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '[A-Z]+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'lower', '[A-Z]+', 'skip 1 direct 0', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '[A-Z]+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'lower', '[A-Z]+', 'skip 0 direct 1', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '[A-Z]+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 1;
SELECT 'lower', '[A-Z]+', 'skip 0 direct 0', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '[A-Z]+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;
SELECT 'lower', '[a-z]+', 'oracle', count() FROM tab_lower WHERE arrayExists(t -> match(t, '[a-z]+'), tokens(lower(msg), 'splitByNonAlpha'));
SELECT 'lower', '[a-z]+', 'skip 1 direct 1', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '[a-z]+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'lower', '[a-z]+', 'skip 1 direct 0', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '[a-z]+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'lower', '[a-z]+', 'skip 0 direct 1', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '[a-z]+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 1;
SELECT 'lower', '[a-z]+', 'skip 0 direct 0', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '[a-z]+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;
SELECT 'lower', '^charg', 'oracle', count() FROM tab_lower WHERE arrayExists(t -> match(t, '^charg'), tokens(lower(msg), 'splitByNonAlpha'));
SELECT 'lower', '^charg', 'skip 1 direct 1', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^charg') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'lower', '^charg', 'skip 1 direct 0', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^charg') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'lower', '^charg', 'skip 0 direct 1', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^charg') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 1;
SELECT 'lower', '^charg', 'skip 0 direct 0', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^charg') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;
SELECT 'lower', '[\\d+, [A-Z]+]', 'oracle', count() FROM tab_lower WHERE arrayExists(t -> arrayExists(p -> match(t, p), ['\\d+', '[A-Z]+']), tokens(lower(msg), 'splitByNonAlpha'));
SELECT 'lower', '[\\d+, [A-Z]+]', 'skip 1 direct 1', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, ['\\d+', '[A-Z]+']) SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'lower', '[\\d+, [A-Z]+]', 'skip 1 direct 0', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, ['\\d+', '[A-Z]+']) SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'lower', '[\\d+, [A-Z]+]', 'skip 0 direct 1', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, ['\\d+', '[A-Z]+']) SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 1;
SELECT 'lower', '[\\d+, [A-Z]+]', 'skip 0 direct 0', count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, ['\\d+', '[A-Z]+']) SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;

SELECT 'upper', '\\D+', 'oracle', count() FROM tab_upper WHERE arrayExists(t -> match(t, '\\D+'), tokens(upper(msg), 'splitByNonAlpha'));
SELECT 'upper', '\\D+', 'skip 1 direct 1', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '\\D+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'upper', '\\D+', 'skip 1 direct 0', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '\\D+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'upper', '\\D+', 'skip 0 direct 1', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '\\D+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 1;
SELECT 'upper', '\\D+', 'skip 0 direct 0', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '\\D+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;
SELECT 'upper', '\\d+', 'oracle', count() FROM tab_upper WHERE arrayExists(t -> match(t, '\\d+'), tokens(upper(msg), 'splitByNonAlpha'));
SELECT 'upper', '\\d+', 'skip 1 direct 1', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '\\d+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'upper', '\\d+', 'skip 1 direct 0', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '\\d+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'upper', '\\d+', 'skip 0 direct 1', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '\\d+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 1;
SELECT 'upper', '\\d+', 'skip 0 direct 0', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '\\d+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;
SELECT 'upper', '[A-Z]+', 'oracle', count() FROM tab_upper WHERE arrayExists(t -> match(t, '[A-Z]+'), tokens(upper(msg), 'splitByNonAlpha'));
SELECT 'upper', '[A-Z]+', 'skip 1 direct 1', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '[A-Z]+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'upper', '[A-Z]+', 'skip 1 direct 0', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '[A-Z]+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'upper', '[A-Z]+', 'skip 0 direct 1', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '[A-Z]+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 1;
SELECT 'upper', '[A-Z]+', 'skip 0 direct 0', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '[A-Z]+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;
SELECT 'upper', '[a-z]+', 'oracle', count() FROM tab_upper WHERE arrayExists(t -> match(t, '[a-z]+'), tokens(upper(msg), 'splitByNonAlpha'));
SELECT 'upper', '[a-z]+', 'skip 1 direct 1', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '[a-z]+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'upper', '[a-z]+', 'skip 1 direct 0', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '[a-z]+') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'upper', '[a-z]+', 'skip 0 direct 1', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '[a-z]+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 1;
SELECT 'upper', '[a-z]+', 'skip 0 direct 0', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '[a-z]+') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;
SELECT 'upper', '^charg', 'oracle', count() FROM tab_upper WHERE arrayExists(t -> match(t, '^charg'), tokens(upper(msg), 'splitByNonAlpha'));
SELECT 'upper', '^charg', 'skip 1 direct 1', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '^charg') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'upper', '^charg', 'skip 1 direct 0', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '^charg') SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'upper', '^charg', 'skip 0 direct 1', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '^charg') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 1;
SELECT 'upper', '^charg', 'skip 0 direct 0', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '^charg') SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;
SELECT 'upper', '[\\d+, [A-Z]+]', 'oracle', count() FROM tab_upper WHERE arrayExists(t -> arrayExists(p -> match(t, p), ['\\d+', '[A-Z]+']), tokens(upper(msg), 'splitByNonAlpha'));
SELECT 'upper', '[\\d+, [A-Z]+]', 'skip 1 direct 1', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, ['\\d+', '[A-Z]+']) SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 1;
SELECT 'upper', '[\\d+, [A-Z]+]', 'skip 1 direct 0', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, ['\\d+', '[A-Z]+']) SETTINGS use_skip_indexes = 1, query_plan_direct_read_from_text_index = 0;
SELECT 'upper', '[\\d+, [A-Z]+]', 'skip 0 direct 1', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, ['\\d+', '[A-Z]+']) SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 1;
SELECT 'upper', '[\\d+, [A-Z]+]', 'skip 0 direct 0', count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, ['\\d+', '[A-Z]+']) SETTINGS use_skip_indexes = 0, query_plan_direct_read_from_text_index = 0;

SELECT '-- the index is used, with the regular expression as written';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^charg')) WHERE explain LIKE '%Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '[A-Z]+')) WHERE explain LIKE '%Granules:%';
SELECT trimLeft(explain) FROM (EXPLAIN indexes = 1 SELECT count() FROM tab_upper WHERE hasAnyTokenRegexp(msg, '[a-z]+')) WHERE explain LIKE '%Granules:%';
SELECT countIf(explain LIKE '%\_\_text\_index\_%') > 0, countIf(explain LIKE '%FUNCTION hasAnyTokenRegexp(%') > 0
FROM (EXPLAIN actions = 1, compact = 0 SELECT count() FROM tab_lower WHERE hasAnyTokenRegexp(msg, '^charg'));

DROP TABLE tab_lower;
DROP TABLE tab_upper;
