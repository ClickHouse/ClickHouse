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
DROP TABLE t_list;

SELECT 'a REPLACE expression is read only for a column that it substitutes';
DROP TABLE IF EXISTS t_replace;
CREATE TABLE t_replace (a UInt64, b UInt64, c UInt64 ALIAS a + 1) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_replace SELECT number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_except_replace ON t_replace (SELECT * EXCEPT b REPLACE (b + 1 AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_list_except_replace ON t_replace (SELECT COLUMNS(a, b) EXCEPT b REPLACE (b + 1 AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_list_replace_unlisted ON t_replace (SELECT COLUMNS(a) REPLACE (b + 1 AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_replace_alias ON t_replace (SELECT * EXCEPT c REPLACE (c AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_list_replace_alias ON t_replace (SELECT COLUMNS(a, b) REPLACE (c AS b) ORDER BY a);
ALTER TABLE t_replace MODIFY COLUMN b Float64 SETTINGS mutations_sync = 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_replace ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
SELECT 'a change of the ALIAS column that a REPLACE expression reads';
ALTER TABLE t_replace MODIFY COLUMN c UInt64 ALIAS a + 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_replace ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_replace ADD PROJECTION p_real (SELECT * EXCEPT b REPLACE (b + 1 AS b) ORDER BY a);
ALTER TABLE t_replace ADD PROJECTION p_real_list (SELECT COLUMNS(a, b) EXCEPT b REPLACE (b + 1 AS b) ORDER BY a);
ALTER TABLE t_replace ADD PROJECTION p_real_unlisted (SELECT COLUMNS(a) REPLACE (b + 1 AS b) ORDER BY a);
DROP TABLE t_replace;

SELECT 'a listed name that is an alias reads the REPLACE expression of the aliased column';
DROP TABLE IF EXISTS t_alias;
CREATE TABLE t_alias (k UInt64, a UInt64, b UInt64, c UInt64 ALIAS a + 1) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_alias SELECT number, number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_with ON t_alias (WITH a AS b SELECT k, COLUMNS(b) REPLACE (c AS a) ORDER BY k);
CREATE HYPOTHETICAL PROJECTION p_select_alias ON t_alias (SELECT k, a AS bb, COLUMNS(bb) REPLACE (c AS a) ORDER BY k);
ALTER TABLE t_alias DROP COLUMN c;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT k FROM t_alias ORDER BY k)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_alias ADD PROJECTION p_real (WITH a AS b SELECT k, COLUMNS(b) REPLACE (c AS a) ORDER BY k); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_alias ADD PROJECTION p_real_select (SELECT k, a AS bb, COLUMNS(bb) REPLACE (c AS a) ORDER BY k); -- { serverError UNKNOWN_IDENTIFIER }
DROP TABLE t_alias;

SELECT 'a matcher inside a REPLACE expression is expanded only when the replacement is read';
DROP TABLE IF EXISTS t_nested;
CREATE TABLE t_nested (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_nested SELECT number, number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_nested_unlisted ON t_nested (SELECT COLUMNS(a) REPLACE (tuple(COLUMNS('^b')) AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_nested_excluded ON t_nested (SELECT COLUMNS('^(a|b)$') EXCEPT b REPLACE (tuple(COLUMNS('^b')) AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_nested_read ON t_nested (SELECT COLUMNS(a, c) REPLACE (tuple(COLUMNS('^b')) AS c) ORDER BY a);
ALTER TABLE t_nested ADD COLUMN b2 UInt64;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_nested ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_nested ADD PROJECTION p_real (SELECT COLUMNS(a) REPLACE (tuple(COLUMNS('^b')) AS b) ORDER BY a);
ALTER TABLE t_nested ADD PROJECTION p_real_excluded (SELECT COLUMNS('^(a|b)$') EXCEPT b REPLACE (tuple(COLUMNS('^b')) AS b) ORDER BY a);
DROP TABLE t_nested;

SELECT 'a qualified matcher reads every REPLACE expression';
DROP TABLE IF EXISTS t_qualified;
CREATE TABLE t_qualified (k UInt64, a Tuple(b UInt64), c UInt64 ALIAS k + 1) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_qualified SELECT number, tuple(number) FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_qualified_asterisk ON t_qualified (SELECT k, tuple(a.* REPLACE (c AS b)) AS x ORDER BY k);
CREATE HYPOTHETICAL PROJECTION p_qualified_list ON t_qualified (SELECT k, tuple(a.COLUMNS(b) REPLACE (c AS b)) AS x ORDER BY k);
CREATE HYPOTHETICAL PROJECTION p_qualified_regexp ON t_qualified (SELECT k, tuple(a.COLUMNS('^b$') REPLACE (c AS b)) AS x ORDER BY k);
ALTER TABLE t_qualified DROP COLUMN c;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT k FROM t_qualified ORDER BY k)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_qualified ADD PROJECTION p_real (SELECT k, tuple(a.* REPLACE (c AS b)) AS x ORDER BY k); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_qualified ADD PROJECTION p_real_list (SELECT k, tuple(a.COLUMNS(b) REPLACE (c AS b)) AS x ORDER BY k); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_qualified ADD PROJECTION p_real_regexp (SELECT k, tuple(a.COLUMNS('^b$') REPLACE (c AS b)) AS x ORDER BY k); -- { serverError UNKNOWN_IDENTIFIER }
DROP TABLE t_qualified;

SELECT 'a matcher inside a REPLACE expression of a qualified matcher is expanded';
DROP TABLE IF EXISTS t_qualified_nested;
CREATE TABLE t_qualified_nested (k UInt64, a Tuple(b UInt64)) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_qualified_nested SELECT number, tuple(number) FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_qualified_nested ON t_qualified_nested (SELECT k, tuple(a.* REPLACE (tuple(COLUMNS('^k')) AS b)) AS x ORDER BY k);
ALTER TABLE t_qualified_nested ADD COLUMN k2 UInt64;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT k FROM t_qualified_nested ORDER BY k)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
DROP TABLE t_qualified_nested;
