-- Tags: no-parallel-replicas, no-random-detach
-- Tag no-parallel-replicas: the test only checks query plans, which parallel replicas change
-- no-random-detach: test checks system.parts
-- Test that the optimizer picks up column statistics
-- (The concrete statistics type, column data type and predicate type don't matter)
-- Checks by the predicate evaluation order in EXPLAIN. This is quite fragile, a better approach would be helpful (maybe 'send_logs_level'?)

SET min_marks_per_part_to_load_statistics = 0;
SET explain_query_plan_default = 'legacy';
SET allow_statistics = 1;
SET use_statistics = 1;
SET mutations_sync = 1;
SET materialize_statistics_on_insert = 1;
SET optimize_move_to_prewhere = 1;
SET allow_reorder_prewhere_conditions = 1; -- CI may inject False, preventing statistics-based reordering of prewhere conditions (test validates a appears before b/c when tdigest stats are used)

DROP TABLE IF EXISTS tab;

CREATE TABLE tab
(
    a Float64 STATISTICS(tdigest),
    b Int64 STATISTICS(tdigest)
) Engine = MergeTree() ORDER BY tuple()
SETTINGS auto_statistics_types = '', default_compression_codec = 'LZ4', enable_adaptive_codec_selection = 0, enable_block_number_column = 0, enable_block_offset_column = 0; -- prewhere reordering falls back to column sizes; pin codec (randomized server-side)

INSERT INTO tab select number, -number FROM system.numbers LIMIT 10000;
SELECT 'After insert';
SELECT trimLeft(replaceRegexpAll(explain, '__table1\.', '')) FROM (EXPLAIN actions=1 SELECT count(*) FROM tab WHERE b < 10 and a < 10) WHERE explain LIKE '%Prewhere%'; -- checks a first, then b (statistics used)
SELECT name, column, statistics from system.parts_columns where (database = currentDatabase()) AND (table = 'tab') AND active;

ALTER TABLE tab DROP STATISTICS a, b;
SELECT 'After drop statistic';
SELECT trimLeft(replaceRegexpAll(explain, '__table1\.', '')) FROM (EXPLAIN actions=1 SELECT count(*) FROM tab WHERE b < 10 and a < 10) WHERE explain LIKE '%Prewhere%'; -- checks b first, then a (statistics not used)

SELECT name, column, statistics from system.parts_columns where (database = currentDatabase()) AND (table = 'tab') AND active;
ALTER TABLE tab ADD STATISTICS a, b TYPE tdigest;
ALTER TABLE tab MATERIALIZE STATISTICS ALL;
INSERT INTO tab select number, -number FROM system.numbers LIMIT 10000;
SELECT 'After add and materialize statistic';
SELECT trimLeft(replaceRegexpAll(explain, '__table1\.', '')) FROM (EXPLAIN actions=1 SELECT count(*) FROM tab WHERE b < 10 and a < 10) WHERE explain LIKE '%Prewhere%'; -- checks a first, then b (statistics used)
SELECT name, column, statistics from system.parts_columns where (database = currentDatabase()) AND (table = 'tab') AND active order by name, column;

OPTIMIZE TABLE tab FINAL;
SELECT 'After merge';
SELECT trimLeft(replaceRegexpAll(explain, '__table1\.', '')) FROM (EXPLAIN actions=1 SELECT count(*) FROM tab WHERE b < 10 and a < 10) WHERE explain LIKE '%Prewhere%'; -- checks a first, then b (statistics used)

ALTER TABLE tab RENAME COLUMN b TO c;
SELECT 'After rename';
SELECT trimLeft(replaceRegexpAll(explain, '__table1\.', '')) FROM (EXPLAIN actions=1 SELECT count(*) FROM tab WHERE c < 10 and a < 10) WHERE explain LIKE '%Prewhere%'; -- checks a first, then c (statistics used)

DROP TABLE IF EXISTS tab;
