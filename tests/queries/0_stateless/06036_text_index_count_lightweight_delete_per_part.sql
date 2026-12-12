-- Tags: no-parallel-replicas
-- no-parallel-replicas: the count from the text index is not used with parallel replicas.

-- A lightweight delete turns off the count from the text index only for the parts that have the delete mask:
-- those parts are read as rows, the other parts are still counted from the index.

SET use_skip_indexes = 1;
SET query_plan_direct_read_from_text_index = 1;
SET optimize_trivial_count_query = 1;
SET query_plan_optimize_count_from_text_index = 1;
SET max_rows_to_group_by = 0; -- make_distributed_plan rejects a nonzero limit
SET make_distributed_plan = 0;
SET serialize_query_plan = 0;
-- The granules pruned by the query condition cache entries of the previous queries disable the optimization.
SET use_query_condition_cache = 0;
-- `max_rows_to_read` with `read_overflow_mode = 'throw'` disables `use_skip_indexes_on_data_read`.
SET max_rows_to_read = 0;
-- The delete writes `_row_exists` into the parts (no patch parts) and is finished when the query returns.
SET lightweight_delete_mode = 'alter_update';
SET lightweight_deletes_sync = 2;
SET apply_mutations_on_fly = 0;

DROP TABLE IF EXISTS tab;

-- One part per partition, so merges never combine the parts.
CREATE TABLE tab
(
    p UInt8,
    id UInt64,
    text String,
    INDEX idx text TYPE text(tokenizer = splitByNonAlpha)
)
ENGINE = MergeTree
PARTITION BY p
ORDER BY id;

INSERT INTO tab SELECT 1, number, if(number % 2 = 0, 'alpha beta', 'gamma') FROM numbers(1000);
INSERT INTO tab SELECT 2, number, if(number % 4 = 0, 'alpha', 'beta') FROM numbers(1000);
INSERT INTO tab SELECT 3, number, if(number % 5 = 0, 'alpha gamma', 'delta') FROM numbers(1000);

SELECT '-- a delete in one part';
-- Removes 50 `alpha beta` and 50 `gamma` rows of partition 1.
DELETE FROM tab WHERE p = 1 AND id < 100;
SYSTEM STOP MERGES tab;

SELECT partition, has_lightweight_delete FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active ORDER BY partition;

-- Partitions 2 and 3 are counted from the index, partition 1 is read as rows.
SELECT trimLeft(explain) FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(text, 'alpha')) WHERE explain LIKE '%AggregatingProjection%' OR explain LIKE '%ReadFromTextIndexCount%';

SELECT count() FROM tab WHERE hasToken(text, 'alpha');
SELECT count() FROM tab WHERE hasToken(text, 'alpha') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT countIf(hasToken(text, 'alpha')) FROM tab SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasAnyTokens(text, ['beta', 'gamma']);
SELECT count() FROM tab WHERE hasAnyTokens(text, ['beta', 'gamma']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT countIf(hasAnyTokens(text, ['beta', 'gamma'])) FROM tab SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasAllTokens(text, ['alpha', 'beta']);
SELECT count() FROM tab WHERE hasAllTokens(text, ['alpha', 'beta']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT countIf(hasAllTokens(text, ['alpha', 'beta'])) FROM tab SETTINGS use_skip_indexes = 0;

SELECT '-- deletes in all parts';
SYSTEM START MERGES tab;
-- Removes 25 `alpha` and 75 `beta` rows of partition 2, 20 `alpha gamma` and 80 `delta` rows of partition 3.
DELETE FROM tab WHERE p IN (2, 3) AND id < 100;
SYSTEM STOP MERGES tab;

SELECT partition, has_lightweight_delete FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active ORDER BY partition;

-- No part can be counted from the index.
SELECT count() FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(text, 'alpha')) WHERE explain LIKE '%ReadFromTextIndexCount%';

SELECT count() FROM tab WHERE hasToken(text, 'alpha');
SELECT count() FROM tab WHERE hasToken(text, 'alpha') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT countIf(hasToken(text, 'alpha')) FROM tab SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasAnyTokens(text, ['beta', 'gamma']);
SELECT count() FROM tab WHERE hasAnyTokens(text, ['beta', 'gamma']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT countIf(hasAnyTokens(text, ['beta', 'gamma'])) FROM tab SETTINGS use_skip_indexes = 0;

SELECT '-- deletes applied by OPTIMIZE FINAL';
SYSTEM START MERGES tab;
OPTIMIZE TABLE tab FINAL;

SELECT partition, has_lightweight_delete FROM system.parts WHERE database = currentDatabase() AND table = 'tab' AND active ORDER BY partition;

-- All parts are counted from the index again.
SELECT trimLeft(explain) FROM (EXPLAIN SELECT count() FROM tab WHERE hasToken(text, 'alpha')) WHERE explain LIKE '%AggregatingProjection%' OR explain LIKE '%ReadFromTextIndexCount%';

SELECT count() FROM tab WHERE hasToken(text, 'alpha');
SELECT count() FROM tab WHERE hasToken(text, 'alpha') SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT countIf(hasToken(text, 'alpha')) FROM tab SETTINGS use_skip_indexes = 0;
SELECT count() FROM tab WHERE hasAnyTokens(text, ['beta', 'gamma']);
SELECT count() FROM tab WHERE hasAnyTokens(text, ['beta', 'gamma']) SETTINGS query_plan_optimize_count_from_text_index = 0;
SELECT countIf(hasAnyTokens(text, ['beta', 'gamma'])) FROM tab SETTINGS use_skip_indexes = 0;

DROP TABLE tab;
