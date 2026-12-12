-- Tags: no-shared-merge-tree
-- no-shared-merge-tree: the engine does not support ALTER TABLE ... MODIFY PRIMARY KEY yet

-- After a change of the primary key alone, the data parts written before it have a previous version of the keys,
-- but their rows are still sorted by the sorting key of the table. FINAL cannot compare such parts with the others
-- by their primary index, so it reads every part as one stream and merges the streams, and it still reads in order:
-- ORDER BY ... LIMIT does not read and sort everything. Only forward, and not when a part is not sorted by the sorting key.

SET allow_experimental_modify_sorting_key = 1;
SET optimize_read_in_order = 1, query_plan_read_in_order = 1, query_plan_enable_optimizations = 1, enable_parallel_replicas = 0;
-- The test is about the order of rows in the parts, not about the direction of the key.
SET force_primary_key_reverse_order = 0;

DROP TABLE IF EXISTS t_modify_key_final_order;

CREATE TABLE t_modify_key_final_order (a UInt64, b UInt64, c UInt64, v UInt64)
ENGINE = ReplacingMergeTree(v) ORDER BY (a, b, c)
SETTINGS index_granularity = 100, index_granularity_bytes = 0, min_bytes_for_wide_part = 0, merge_parts_with_previous_sorting_key = 0;

SYSTEM STOP MERGES t_modify_key_final_order;
INSERT INTO t_modify_key_final_order SELECT number, number % 10, number, 1 FROM numbers(10000);
ALTER TABLE t_modify_key_final_order MODIFY PRIMARY KEY a;
-- Half of these rows replace the rows of the first part.
INSERT INTO t_modify_key_final_order SELECT number + 5000, number % 10, number + 5000, 2 FROM numbers(10000);

SELECT '-- the parts';
SELECT sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_final_order' AND active GROUP BY ALL ORDER BY ALL;

SELECT '-- FINAL reads in order';
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT a, b, c FROM t_modify_key_final_order FINAL ORDER BY a, b, c LIMIT 3);
SELECT a, b, c, v FROM t_modify_key_final_order FINAL ORDER BY a, b, c LIMIT 3;
SELECT a, b, c, v FROM t_modify_key_final_order FINAL ORDER BY a, b, c LIMIT 3 OFFSET 4998;
SELECT count(), sum(v), groupArray(a) = arraySort(groupArray(a)) FROM (SELECT a, v FROM t_modify_key_final_order FINAL ORDER BY a, b, c);
SELECT count(), sum(v) FROM (SELECT a, v FROM t_modify_key_final_order FINAL ORDER BY a, b, c SETTINGS optimize_read_in_order = 0);

SELECT '-- but not in reverse order';
SELECT countIf(explain LIKE '%Read type: InReverseOrder%') FROM (EXPLAIN actions = 1 SELECT a, b, c FROM t_modify_key_final_order FINAL ORDER BY a DESC, b DESC, c DESC LIMIT 3);
SELECT a, b, c, v FROM t_modify_key_final_order FINAL ORDER BY a DESC, b DESC, c DESC LIMIT 3;

SELECT '-- and not when a part is not sorted by the sorting key';
ALTER TABLE t_modify_key_final_order MODIFY PRIMARY KEY c, MODIFY ORDER BY (c, a, b);
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT a, b, c FROM t_modify_key_final_order FINAL ORDER BY c, a, b LIMIT 3);
SELECT a, b, c, v FROM t_modify_key_final_order FINAL ORDER BY c, a, b LIMIT 3;
SELECT count(), sum(v) FROM (SELECT a, v FROM t_modify_key_final_order FINAL ORDER BY c, a, b);

SELECT '-- after the parts are rewritten';
SYSTEM START MERGES t_modify_key_final_order;
OPTIMIZE TABLE t_modify_key_final_order FINAL;
SELECT sorting_key_version, count() FROM system.parts
WHERE database = currentDatabase() AND table = 't_modify_key_final_order' AND active GROUP BY ALL ORDER BY ALL;
SELECT countIf(explain LIKE '%Read type: InOrder%') FROM (EXPLAIN actions = 1 SELECT a, b, c FROM t_modify_key_final_order FINAL ORDER BY c, a, b LIMIT 3);
SELECT a, b, c, v FROM t_modify_key_final_order FINAL ORDER BY c, a, b LIMIT 3;
SELECT count(), sum(v) FROM (SELECT a, v FROM t_modify_key_final_order FINAL ORDER BY c, a, b);

DROP TABLE t_modify_key_final_order;
