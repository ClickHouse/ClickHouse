-- a column that `EXCEPT` removes or `REPLACE` substitutes is not read, so a change of its type keeps a hypothetical projection applicable
-- Random settings limits: optimize_read_in_order=(1, None)

SET enable_parallel_replicas = 0, optimize_use_projections = 1;

DROP TABLE IF EXISTS t_except;
CREATE TABLE t_except (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_except SELECT number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_regexp ON t_except (SELECT COLUMNS('^(a|b)$') EXCEPT b ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_star ON t_except (SELECT * EXCEPT b ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_except_regexp ON t_except (SELECT * EXCEPT ('^b') ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_replace ON t_except (SELECT * REPLACE (a + 1 AS b) ORDER BY a);
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_except ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';

SELECT 'a change of the removed column';
ALTER TABLE t_except MODIFY COLUMN b Float64 SETTINGS mutations_sync = 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_except ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';

SELECT 'a change of a column they read';
ALTER TABLE t_except MODIFY COLUMN a UInt32 SETTINGS mutations_sync = 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_except ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_except ADD PROJECTION p_real (SELECT COLUMNS('^(a|b)$') EXCEPT b ORDER BY a);
DROP TABLE t_except;

SELECT 'EXCEPT STRICT needs the removed column, as ADD PROJECTION does';
DROP TABLE IF EXISTS t_strict;
CREATE TABLE t_strict (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_strict SELECT number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_strict ON t_strict (SELECT COLUMNS('^(a|b)$') EXCEPT STRICT b ORDER BY a);
ALTER TABLE t_strict MODIFY COLUMN b Float64 SETTINGS mutations_sync = 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_strict ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_strict DROP COLUMN b;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_strict ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_strict ADD PROJECTION p_real (SELECT COLUMNS('^(a|b)$') EXCEPT STRICT b ORDER BY a); -- { serverError BAD_ARGUMENTS }
DROP TABLE t_strict;
