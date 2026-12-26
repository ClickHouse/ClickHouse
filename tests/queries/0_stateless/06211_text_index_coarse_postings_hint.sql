-- Tags: no-parallel-replicas
-- Tag no-parallel-replicas -- direct read is not compatible with parallel replicas

-- A text index with `coarse_granularity` is read only as a hint: the plan keeps the original predicate,
-- and `count` is not answered from the index.

SET explain_query_plan_default = 'legacy';
SET enable_analyzer = 1;
SET force_primary_key_reverse_order = 0;
SET use_query_condition_cache = 0;
SET use_skip_indexes = 1;
SET query_plan_direct_read_from_text_index = 1;
SET query_plan_text_index_add_hint = 1;
SET optimize_trivial_count_query = 1;
SET query_plan_optimize_count_from_text_index = 1;
SET serialize_query_plan = 0;
SET make_distributed_plan = 0;

DROP TABLE IF EXISTS tab_coarse;
DROP TABLE IF EXISTS tab_exact;

CREATE TABLE tab_coarse
(
    id UInt64,
    s String,
    arr Array(String),
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'pfor', coarse_granularity = 64),
    INDEX idx_arr arr TYPE text(tokenizer = array, posting_list_codec = 'pfor', coarse_granularity = 64)
)
ENGINE = MergeTree ORDER BY id
SETTINGS allow_experimental_text_index_coarse_granularity = 1, index_granularity = 256, index_granularity_bytes = '100Mi';

CREATE TABLE tab_exact
(
    id UInt64,
    s String,
    arr Array(String),
    INDEX idx s TYPE text(tokenizer = splitByNonAlpha, posting_list_codec = 'pfor'),
    INDEX idx_arr arr TYPE text(tokenizer = array, posting_list_codec = 'pfor')
)
ENGINE = MergeTree ORDER BY id
SETTINGS index_granularity = 256, index_granularity_bytes = '100Mi';

INSERT INTO tab_coarse SELECT number, concat('common', if(number % 331 = 11, ' rare', '')), [toString(number % 10)] FROM numbers(8192);
INSERT INTO tab_exact SELECT * FROM tab_coarse;

SELECT 'coarse index adds a hint', count() > 0
FROM (EXPLAIN actions = 1 SELECT sum(id) FROM tab_coarse WHERE hasToken(s, 'rare'))
WHERE explain LIKE '%INPUT%\_\_text\_index%';

SELECT 'coarse index keeps the predicate', count() > 0
FROM (EXPLAIN actions = 1 SELECT sum(id) FROM tab_coarse WHERE hasToken(s, 'rare'))
WHERE explain LIKE '%FUNCTION hasToken%';

SELECT 'exact index removes the predicate', count()
FROM (EXPLAIN actions = 1 SELECT sum(id) FROM tab_exact WHERE hasToken(s, 'rare'))
WHERE explain LIKE '%FUNCTION hasToken%';

SELECT 'coarse index keeps the predicate of hasAllTokens', count() > 0
FROM (EXPLAIN actions = 1 SELECT sum(id) FROM tab_coarse WHERE hasAllTokens(s, ['common', 'rare']))
WHERE explain LIKE '%FUNCTION hasAllTokens%';

SELECT 'coarse index keeps the predicate of LIKE', count() > 0
FROM (EXPLAIN actions = 1 SELECT sum(id) FROM tab_coarse WHERE s LIKE '%are%')
WHERE explain LIKE '%FUNCTION like%';

SELECT 'coarse array index keeps the predicate of has', count() > 0
FROM (EXPLAIN actions = 1 SELECT sum(id) FROM tab_coarse WHERE has(arr, '7'))
WHERE explain LIKE '%FUNCTION has(%';

SELECT 'exact array index removes the predicate of has', count()
FROM (EXPLAIN actions = 1 SELECT sum(id) FROM tab_exact WHERE has(arr, '7'))
WHERE explain LIKE '%FUNCTION has(%';

SELECT 'no hint, no direct read', count()
FROM (EXPLAIN actions = 1 SELECT sum(id) FROM tab_coarse WHERE hasToken(s, 'rare') SETTINGS query_plan_text_index_add_hint = 0)
WHERE explain LIKE '%INPUT%\_\_text\_index%';

SELECT 'coarse index has no count from the index', count()
FROM (EXPLAIN SELECT count() FROM tab_coarse WHERE hasToken(s, 'rare'))
WHERE explain LIKE '%ReadFromTextIndexCount%';

SELECT 'exact index has count from the index', count()
FROM (EXPLAIN SELECT count() FROM tab_exact WHERE hasToken(s, 'rare'))
WHERE explain LIKE '%ReadFromTextIndexCount%';

-- A block of 64 rows lies in one granule of 256 rows, so the coarse index skips the same granules as the exact one.
-- 'rare' is in 25 rows, more than 256 rows apart.
SELECT 'coarse index skips granules like the exact one', coarse = exact, has(coarse, 'Granules: 25/32')
FROM
(
    SELECT groupArray(trim(explain)) AS coarse
    FROM (EXPLAIN indexes = 1 SELECT sum(id) FROM tab_coarse WHERE hasToken(s, 'rare')
        SETTINGS use_skip_indexes_on_data_read = 0, query_plan_direct_read_from_text_index = 0)
    WHERE explain LIKE '%Granules:%'
) AS c,
(
    SELECT groupArray(trim(explain)) AS exact
    FROM (EXPLAIN indexes = 1 SELECT sum(id) FROM tab_exact WHERE hasToken(s, 'rare')
        SETTINGS use_skip_indexes_on_data_read = 0, query_plan_direct_read_from_text_index = 0)
    WHERE explain LIKE '%Granules:%'
) AS e;

SELECT 'results';
SELECT count(), sum(id) FROM tab_coarse WHERE hasToken(s, 'rare');
SELECT count(), sum(id) FROM tab_exact WHERE hasToken(s, 'rare');
SELECT count() FROM tab_coarse WHERE has(arr, '7');
SELECT count() FROM tab_exact WHERE has(arr, '7');
SELECT count() FROM tab_coarse WHERE hasToken(s, 'rare') SETTINGS query_plan_text_index_add_hint = 0;

DROP TABLE tab_coarse;
DROP TABLE tab_exact;
