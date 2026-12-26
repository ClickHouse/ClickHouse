-- Tags: memory-engine

-- The rows of a `Memory` table hidden by a row policy, filtered out by `PREWHERE` or not picked by lazy materialization
-- must not be cast to the type set by `ALTER TABLE ... MODIFY COLUMN`: the conversion error would disclose them.

DROP ROW POLICY IF EXISTS policy_05978 ON t_memory_cast;
DROP ROW POLICY IF EXISTS policy_05978 ON t_memory_cast_compressed;
DROP TABLE IF EXISTS t_memory_cast;
DROP TABLE IF EXISTS t_memory_cast_compressed;

-- The hidden row must be in the same stored block as a visible one.
SET max_insert_block_size = 1000;

CREATE TABLE t_memory_cast (k UInt64, v String) ENGINE = Memory;
INSERT INTO t_memory_cast VALUES (1, '3'), (2, 'hidden');
ALTER TABLE t_memory_cast MODIFY COLUMN v UInt64;
ALTER TABLE t_memory_cast ADD COLUMN w UInt64;

CREATE TABLE t_memory_cast_compressed (k UInt64, v String) ENGINE = Memory SETTINGS compress = 1;
INSERT INTO t_memory_cast_compressed VALUES (1, '3'), (2, 'hidden');
ALTER TABLE t_memory_cast_compressed MODIFY COLUMN v UInt64;

SELECT 'prewhere';
SELECT k, v, w FROM t_memory_cast PREWHERE k = 1;
SELECT k, w FROM t_memory_cast PREWHERE k = 1;
SELECT k, v FROM t_memory_cast_compressed PREWHERE k = 1;
SELECT k, v FROM t_memory_cast PREWHERE k = 1 ORDER BY v LIMIT 1 SETTINGS use_top_k_dynamic_filtering = 1;
SELECT k, v FROM t_memory_cast_compressed PREWHERE k = 1 ORDER BY v LIMIT 1 SETTINGS use_top_k_dynamic_filtering = 1;
SELECT k, v FROM t_memory_cast PREWHERE k = 2; -- { serverError CANNOT_PARSE_TEXT }

CREATE ROW POLICY policy_05978 ON t_memory_cast FOR SELECT USING k = 1 TO CURRENT_USER;
CREATE ROW POLICY policy_05978 ON t_memory_cast_compressed FOR SELECT USING k = 1 TO CURRENT_USER;

SELECT 'row policy';
SELECT k, v, w FROM t_memory_cast;
SELECT k, v FROM t_memory_cast_compressed;
SELECT k, v, w FROM t_memory_cast WHERE v = 3 SETTINGS optimize_move_to_prewhere = 0;
SELECT k, v FROM t_memory_cast ORDER BY v LIMIT 1 SETTINGS use_top_k_dynamic_filtering = 1;

SELECT 'lazy materialization';
SELECT k, v, w FROM t_memory_cast ORDER BY k LIMIT 1
SETTINGS query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 10;
SELECT k, w FROM t_memory_cast ORDER BY k LIMIT 1
SETTINGS query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 10;
SELECT k, v FROM t_memory_cast_compressed ORDER BY k LIMIT 1
SETTINGS query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 10;

DROP ROW POLICY policy_05978 ON t_memory_cast;
DROP ROW POLICY policy_05978 ON t_memory_cast_compressed;
DROP TABLE t_memory_cast;
DROP TABLE t_memory_cast_compressed;

SELECT 'subcolumns';
CREATE TABLE t_memory_subcolumn (k UInt64, s String) ENGINE = Memory SETTINGS compress = 1;
INSERT INTO t_memory_subcolumn SELECT number, repeat('x', 100) FROM numbers(1000);
SELECT sum(s.size) FROM t_memory_subcolumn PREWHERE k % 2 = 0;
SELECT sum(s.size) FROM t_memory_subcolumn PREWHERE k % 2 = 0 SETTINGS max_memory_usage = 1000000;
SELECT k, s.size FROM t_memory_subcolumn ORDER BY k LIMIT 1
SETTINGS query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 10;
DROP TABLE t_memory_subcolumn;

SELECT 'subcolumns after alter';
CREATE TABLE t_memory_subcolumn_alter (k UInt64, a Array(String), m Map(String, String)) ENGINE = Memory SETTINGS compress = 1;
INSERT INTO t_memory_subcolumn_alter VALUES
    (1, arrayMap(i -> repeat('x', 1000), range(5000)), map('a', '3')),
    (2, arrayMap(i -> repeat('y', 1000), range(5000)), map('a', 'hidden'));
ALTER TABLE t_memory_subcolumn_alter MODIFY COLUMN a Array(UInt64);
ALTER TABLE t_memory_subcolumn_alter MODIFY COLUMN m Map(String, UInt64);
SELECT a.size0 FROM t_memory_subcolumn_alter PREWHERE k = 1 SETTINGS max_memory_usage = 1000000;
SELECT k, a.size0 FROM t_memory_subcolumn_alter ORDER BY k LIMIT 1
SETTINGS query_plan_optimize_lazy_materialization = 1, query_plan_max_limit_for_lazy_materialization = 10, max_memory_usage = 1000000;
SELECT m.keys, m.values FROM t_memory_subcolumn_alter PREWHERE k = 1;
SELECT m.values FROM t_memory_subcolumn_alter PREWHERE k = 2; -- { serverError CANNOT_PARSE_TEXT }
DROP TABLE t_memory_subcolumn_alter;
