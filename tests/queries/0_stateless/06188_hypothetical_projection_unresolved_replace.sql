-- a `REPLACE` replacement that the analyzer does not resolve reads nothing, so a change of a column that only it names keeps a hypothetical projection applicable
-- Random settings limits: optimize_read_in_order=(1, None)

SET enable_parallel_replicas = 0, optimize_use_projections = 1;

DROP TABLE IF EXISTS t_unresolved;
CREATE TABLE t_unresolved (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_unresolved SELECT number, number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_list_nested ON t_unresolved (SELECT COLUMNS(a) REPLACE (tuple(COLUMNS('^c$')) AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_regexp_nested ON t_unresolved (SELECT COLUMNS('^a$') REPLACE (tuple(COLUMNS('^c$')) AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_list ON t_unresolved (SELECT COLUMNS(a) REPLACE (c + 1 AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_regexp ON t_unresolved (SELECT COLUMNS('^a$') REPLACE (c + 1 AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_except_first ON t_unresolved (SELECT COLUMNS('^(a|b)$') EXCEPT b REPLACE (c + 1 AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_star_except_first ON t_unresolved (SELECT * EXCEPT (b, c) REPLACE (c + 1 AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_replace_first ON t_unresolved (SELECT COLUMNS('^(a|b)$') REPLACE (a + 1 AS b) REPLACE (c + 1 AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_regexp_absent ON t_unresolved (SELECT COLUMNS('^[ad]$') REPLACE (c + 1 AS d) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_used ON t_unresolved (SELECT COLUMNS(a, b) REPLACE (tuple(COLUMNS('^c$')) AS b) ORDER BY a);

SELECT 'a change of a column that only an unresolved replacement names';
ALTER TABLE t_unresolved MODIFY COLUMN c Float64 SETTINGS mutations_sync = 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_unresolved ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_unresolved ADD PROJECTION p_real_list (SELECT COLUMNS(a) REPLACE (c + 1 AS b) ORDER BY a);
ALTER TABLE t_unresolved ADD PROJECTION p_real_regexp (SELECT COLUMNS('^a$') REPLACE (tuple(COLUMNS('^c$')) AS b) ORDER BY a);
ALTER TABLE t_unresolved DROP PROJECTION p_real_list, DROP PROJECTION p_real_regexp;

SELECT 'the column is dropped';
ALTER TABLE t_unresolved DROP COLUMN c;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_unresolved ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_unresolved ADD PROJECTION p_real_list (SELECT COLUMNS(a) REPLACE (c + 1 AS b) ORDER BY a);
DROP TABLE t_unresolved;

SELECT 'a replacement that can read the column stays bound';
DROP TABLE IF EXISTS t_guard;
CREATE TABLE t_guard (k UInt64, a UInt64, b UInt64, c UInt64 ALIAS a + 1) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_guard SELECT number, number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_with_alias ON t_guard (WITH a AS b SELECT k, COLUMNS(b) REPLACE (c AS a) ORDER BY k);
CREATE HYPOTHETICAL PROJECTION p_alias_inside ON t_guard (SELECT COLUMNS(k) REPLACE (tuple(c AS x) AS b), x ORDER BY k);
CREATE HYPOTHETICAL PROJECTION p_qualified_name ON t_guard (SELECT k, COLUMNS(one.a) REPLACE (c AS a) ORDER BY k);
CREATE HYPOTHETICAL PROJECTION p_apply_lambda ON t_guard (SELECT k, COLUMNS(a) APPLY (x -> tuple(COLUMNS(x) REPLACE (c AS a))) ORDER BY k);
ALTER TABLE t_guard DROP COLUMN c;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT k FROM t_guard ORDER BY k)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_guard ADD PROJECTION p_real (WITH a AS b SELECT k, COLUMNS(b) REPLACE (c AS a) ORDER BY k); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_guard ADD PROJECTION p_real (SELECT COLUMNS(k) REPLACE (tuple(c AS x) AS b), x ORDER BY k); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_guard ADD PROJECTION p_real (SELECT k, COLUMNS(one.a) REPLACE (c AS a) ORDER BY k); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_guard ADD PROJECTION p_real (SELECT k, COLUMNS(a) APPLY (x -> tuple(COLUMNS(x) REPLACE (c AS a))) ORDER BY k); -- { serverError UNKNOWN_IDENTIFIER }
DROP TABLE t_guard;

SELECT 'with virtual columns, an asterisk matches a name that is not a column';
SET asterisk_include_virtual_columns = 1;
DROP TABLE IF EXISTS t_virtual;
CREATE TABLE t_virtual (a UInt64, b UInt64, c UInt64 ALIAS a + 1) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0,
    allow_commit_order_projection = 1, enable_block_number_column = 1, enable_block_offset_column = 1;
INSERT INTO t_virtual SELECT number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_virtual ON t_virtual (SELECT * EXCEPT c REPLACE (c AS _part_offset) ORDER BY a);
ALTER TABLE t_virtual DROP COLUMN c;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_virtual ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_virtual ADD PROJECTION p_real (SELECT * EXCEPT c REPLACE (c AS _part_offset) ORDER BY a); -- { serverError UNKNOWN_IDENTIFIER }
DROP TABLE t_virtual;

SET asterisk_include_virtual_columns = 0;
DROP TABLE IF EXISTS t_count;
CREATE TABLE t_count (a UInt64, b UInt64, c UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_count SELECT number, number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_count_star ON t_count (SELECT a, count(* REPLACE (c + 1 AS b)) GROUP BY a);
CREATE HYPOTHETICAL PROJECTION p_count_distinct ON t_count (SELECT a, countDistinct(* REPLACE (c + 1 AS b)) GROUP BY a);
SELECT 'the asterisk that count drops';
ALTER TABLE t_count ADD COLUMN d UInt64;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a, count() FROM t_count GROUP BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_count MODIFY COLUMN c Float64 SETTINGS mutations_sync = 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a, count() FROM t_count GROUP BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_count DROP COLUMN c;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a, count() FROM t_count GROUP BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_count ADD PROJECTION p_real (SELECT a, count(* REPLACE (c + 1 AS b)) GROUP BY a);
ALTER TABLE t_count ADD PROJECTION p_real2 (SELECT a, countDistinct(* REPLACE (c + 1 AS b)) GROUP BY a); -- { serverError UNKNOWN_IDENTIFIER }
DROP TABLE t_count;

SELECT 'a regexp target that names a subcolumn';
DROP TABLE IF EXISTS t_subcolumn;
CREATE TABLE t_subcolumn (a Tuple(x UInt64), c UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_subcolumn SELECT tuple(number), number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_regexp_subcolumn ON t_subcolumn (SELECT COLUMNS('^(a|a\\.x)$') REPLACE (c + 1 AS `a.x`) ORDER BY a);
ALTER TABLE t_subcolumn DROP COLUMN c;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_subcolumn ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_subcolumn ADD PROJECTION p_real (SELECT COLUMNS('^(a|a\\.x)$') REPLACE (c + 1 AS `a.x`) ORDER BY a);
DROP TABLE t_subcolumn;

SELECT 'a regexp target that names an EPHEMERAL column, and one that names an ALIAS column';
DROP TABLE IF EXISTS t_kinds;
CREATE TABLE t_kinds (a UInt64, e UInt64 EPHEMERAL, al UInt64 ALIAS a, c UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_kinds (a, c) SELECT number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_regexp_ephemeral ON t_kinds (SELECT COLUMNS('^(a|e)$') REPLACE (c + 1 AS e) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_regexp_alias ON t_kinds (SELECT COLUMNS('^(a|al)$') REPLACE (c + 1 AS al) ORDER BY a);
ALTER TABLE t_kinds DROP COLUMN c;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_kinds ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_kinds ADD PROJECTION p_real (SELECT COLUMNS('^(a|e)$') REPLACE (c + 1 AS e) ORDER BY a);
ALTER TABLE t_kinds ADD PROJECTION p_real2 (SELECT COLUMNS('^(a|al)$') REPLACE (c + 1 AS al) ORDER BY a); -- { serverError UNKNOWN_IDENTIFIER }
DROP TABLE t_kinds;

SELECT 'an applied replacement that reads only an ALIAS column stays bound';
DROP TABLE IF EXISTS t_used;
CREATE TABLE t_used (a UInt64, b UInt64, al UInt64 ALIAS a, m UInt64 MATERIALIZED a, x UInt64 ALIAS a + 1) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_used (a, b) SELECT number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_used_list ON t_used (SELECT COLUMNS(a, b) REPLACE (x AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_used_alias ON t_used (SELECT COLUMNS('^(a|al)$') REPLACE (x AS al) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_used_materialized ON t_used (SELECT COLUMNS('^(a|m)$') REPLACE (x AS m) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_used_ordinary ON t_used (SELECT COLUMNS('^(a|b)$') REPLACE (x AS b) ORDER BY a);
ALTER TABLE t_used MODIFY COLUMN x UInt64 ALIAS a + 2;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_used ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_used ADD PROJECTION p_real (SELECT COLUMNS(a, b) REPLACE (x AS b) ORDER BY a);
ALTER TABLE t_used ADD PROJECTION p_real2 (SELECT COLUMNS('^(a|al)$') REPLACE (x AS al) ORDER BY a);
ALTER TABLE t_used ADD PROJECTION p_real3 (SELECT COLUMNS('^(a|m)$') REPLACE (x AS m) ORDER BY a);
ALTER TABLE t_used ADD PROJECTION p_real4 (SELECT COLUMNS('^(a|b)$') REPLACE (x AS b) ORDER BY a);
DROP TABLE t_used;

SELECT 'an EPHEMERAL regexp target that becomes an ordinary column';
DROP TABLE IF EXISTS t_kind_change;
CREATE TABLE t_kind_change (a UInt64, e UInt64 EPHEMERAL, f UInt64 EPHEMERAL 1, c UInt64) ENGINE = MergeTree ORDER BY tuple()
SETTINGS index_granularity = 10, index_granularity_bytes = 0, add_minmax_index_for_numeric_columns = 0;
INSERT INTO t_kind_change (a, c) SELECT number, number FROM numbers(100);
CREATE HYPOTHETICAL PROJECTION p_ephemeral_to_default ON t_kind_change (SELECT COLUMNS('^(a|e)$') REPLACE (c + 1 AS e) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_ephemeral_except ON t_kind_change (SELECT COLUMNS('^(a|e)$') EXCEPT e REPLACE (c + 1 AS e) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_ephemeral_nested ON t_kind_change (SELECT COLUMNS('^a$') REPLACE (tuple(COLUMNS('^(a|e)$') REPLACE (c + 1 AS e)) AS b) ORDER BY a);
CREATE HYPOTHETICAL PROJECTION p_ephemeral_same_kind ON t_kind_change (SELECT COLUMNS('^(a|f)$') REPLACE (c + 1 AS f) ORDER BY a);
ALTER TABLE t_kind_change MODIFY COLUMN e UInt64 DEFAULT 0;
ALTER TABLE t_kind_change MODIFY COLUMN f UInt64 EPHEMERAL 2;
ALTER TABLE t_kind_change DROP COLUMN c;
SELECT trim(explain) FROM (EXPLAIN WHATIF SELECT a FROM t_kind_change ORDER BY a)
WHERE explain LIKE 'With %' OR explain LIKE '  status:%' OR explain LIKE '  reason:%no longer matches%';
ALTER TABLE t_kind_change ADD PROJECTION p_real (SELECT COLUMNS('^(a|e)$') REPLACE (c + 1 AS e) ORDER BY a); -- { serverError UNKNOWN_IDENTIFIER }
ALTER TABLE t_kind_change ADD PROJECTION p_real2 (SELECT COLUMNS('^(a|e)$') EXCEPT e REPLACE (c + 1 AS e) ORDER BY a);
ALTER TABLE t_kind_change ADD PROJECTION p_real3 (SELECT COLUMNS('^a$') REPLACE (tuple(COLUMNS('^(a|e)$') REPLACE (c + 1 AS e)) AS b) ORDER BY a);
ALTER TABLE t_kind_change ADD PROJECTION p_real4 (SELECT COLUMNS('^(a|f)$') REPLACE (c + 1 AS f) ORDER BY a);
DROP TABLE t_kind_change;
