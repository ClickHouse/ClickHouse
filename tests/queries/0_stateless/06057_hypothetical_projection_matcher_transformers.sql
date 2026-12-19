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

SELECT 'a column that is also read stays bound';
DROP TABLE IF EXISTS t_read;
CREATE TABLE t_read (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_read SELECT number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_replace_reads ON t_read (SELECT * REPLACE (b + 1 AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_except_reads ON t_read (SELECT * EXCEPT b, toString(b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_apply_except ON t_read (SELECT * APPLY (toString) EXCEPT b ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_except_apply ON t_read (SELECT * EXCEPT b APPLY (x -> x + b) ORDER BY a);
ALTER TABLE t_read MODIFY COLUMN b Float64 SETTINGS mutations_sync = 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_read ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
DROP TABLE t_read;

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

SELECT 'a list needs the removed column to exist, not its type';
DROP TABLE IF EXISTS t_list;
CREATE TABLE t_list (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_list SELECT number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_list ON t_list (SELECT COLUMNS(a, b) EXCEPT b ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_list_replace ON t_list (SELECT COLUMNS(a, b) REPLACE (a + 1 AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_list_replace_reads ON t_list (SELECT COLUMNS(a, b) REPLACE (b + 1 AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_list_apply_except ON t_list (SELECT COLUMNS(a, b) APPLY (toString) EXCEPT b ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_list_lambda ON t_list (SELECT arrayMap(b -> tuple(COLUMNS(a, b)), [1]) AS m, a ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_list_lambda_except ON t_list (SELECT arrayMap(b -> tuple(COLUMNS(a, b) EXCEPT b), [1]) AS m, a ORDER BY a);
ALTER TABLE t_list MODIFY COLUMN b Float64 SETTINGS mutations_sync = 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_list ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_list ADD PROJECTION p_real (SELECT COLUMNS(a, b) EXCEPT b ORDER BY a);
ALTER TABLE t_list DROP PROJECTION p_real SETTINGS mutations_sync = 2;
ALTER TABLE t_list DROP COLUMN b SETTINGS mutations_sync = 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_list ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_list ADD PROJECTION p_real (SELECT COLUMNS(a, b) EXCEPT b ORDER BY a); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_list ADD PROJECTION p_real_lambda (SELECT arrayMap(b -> tuple(COLUMNS(a, b)), [1]) AS m, a ORDER BY a);
ALTER TABLE t_list ADD PROJECTION p_real_lambda_except (SELECT arrayMap(b -> tuple(COLUMNS(a, b) EXCEPT b), [1]) AS m, a ORDER BY a);
DROP TABLE t_list;

SELECT 'a name that is not a column does not bind a hypothetical projection';
DROP TABLE IF EXISTS t_absent;
CREATE TABLE t_absent (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_absent SELECT number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_absent_except ON t_absent (SELECT COLUMNS(a) EXCEPT (b, c) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_absent_list ON t_absent (WITH a AS x SELECT COLUMNS(x) ORDER BY a);
ALTER TABLE t_absent ADD COLUMN c UInt64, ADD COLUMN x UInt64;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_absent ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_absent ADD PROJECTION p_real_except (SELECT COLUMNS(a) EXCEPT (b, c) ORDER BY a);
ALTER TABLE t_absent ADD PROJECTION p_real_list (WITH a AS x SELECT COLUMNS(x) ORDER BY a);
ALTER TABLE t_absent DROP PROJECTION p_real_except, DROP PROJECTION p_real_list SETTINGS mutations_sync = 2;
ALTER TABLE t_absent DROP COLUMN b SETTINGS mutations_sync = 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_absent ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
DROP TABLE t_absent;

SELECT 'a qualified list and EXCEPT need the removed column to exist, not its type';
DROP TABLE IF EXISTS t_qualified_list;
CREATE TABLE t_qualified_list (a UInt64, b UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_qualified_list SELECT number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_qualified_list ON t_qualified_list (SELECT one.COLUMNS(a, b) EXCEPT b ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_qualified_list_reads ON t_qualified_list (SELECT one.COLUMNS(a, b) REPLACE (b + 1 AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_qualified_strict ON t_qualified_list (SELECT one.* EXCEPT STRICT b ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_qualified_list_strict ON t_qualified_list (SELECT one.COLUMNS(a, b) REPLACE STRICT (a + 1 AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_list_qualified_names ON t_qualified_list (SELECT COLUMNS(one.a, one.b) EXCEPT b ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_qualified_list_lambda ON t_qualified_list (SELECT arrayMap(b -> tuple(one.COLUMNS(a, b) EXCEPT b), [1]) AS m, a ORDER BY a);
ALTER TABLE t_qualified_list MODIFY COLUMN b Float64 SETTINGS mutations_sync = 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_qualified_list ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_qualified_list ADD PROJECTION p_real (SELECT one.COLUMNS(a, b) EXCEPT b ORDER BY a);
ALTER TABLE t_qualified_list DROP PROJECTION p_real SETTINGS mutations_sync = 2;
ALTER TABLE t_qualified_list DROP COLUMN b SETTINGS mutations_sync = 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_qualified_list ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_qualified_list ADD PROJECTION p_real (SELECT one.COLUMNS(a, b) EXCEPT b ORDER BY a);
ALTER TABLE t_qualified_list ADD PROJECTION p_real_strict (SELECT one.* EXCEPT STRICT b ORDER BY a); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_qualified_list ADD PROJECTION p_real_list_strict (SELECT one.COLUMNS(a, b) REPLACE STRICT (a + 1 AS b) ORDER BY a); -- { serverError BAD_ARGUMENTS }
ALTER TABLE t_qualified_list ADD PROJECTION p_real_qualified_names (SELECT COLUMNS(one.a, one.b) EXCEPT b ORDER BY a); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_qualified_list ADD PROJECTION p_real_qualified_list_lambda (SELECT arrayMap(b -> tuple(one.COLUMNS(a, b) EXCEPT b), [1]) AS m, a ORDER BY a);
DROP TABLE t_qualified_list;
