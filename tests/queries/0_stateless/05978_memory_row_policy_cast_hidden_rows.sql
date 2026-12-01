-- The values of the rows hidden by a row policy or filtered out by PREWHERE must not be cast to the type set by
-- MODIFY COLUMN, otherwise the conversion error discloses them.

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
SELECT k, v FROM t_memory_cast_compressed PREWHERE k = 1;
SELECT k, v FROM t_memory_cast PREWHERE k = 2; -- { serverError CANNOT_PARSE_TEXT }

CREATE ROW POLICY p_05978 ON t_memory_cast USING k = 1 TO ALL;
CREATE ROW POLICY p_05978 ON t_memory_cast_compressed USING k = 1 TO ALL;

SELECT 'row policy';
SELECT k, v, w FROM t_memory_cast;
SELECT k, v FROM t_memory_cast_compressed;
SELECT k, v, w FROM t_memory_cast WHERE v = 3 SETTINGS optimize_move_to_prewhere = 0;

SELECT 'lazy materialization';
SELECT k, v, w FROM t_memory_cast ORDER BY k LIMIT 1 SETTINGS query_plan_optimize_lazy_materialization = 1;
SELECT k, v FROM t_memory_cast_compressed ORDER BY k LIMIT 1 SETTINGS query_plan_optimize_lazy_materialization = 1;

DROP ROW POLICY p_05978 ON t_memory_cast;
DROP ROW POLICY p_05978 ON t_memory_cast_compressed;

DROP TABLE t_memory_cast;
DROP TABLE t_memory_cast_compressed;
