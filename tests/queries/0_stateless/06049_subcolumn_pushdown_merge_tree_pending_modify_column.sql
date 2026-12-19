-- A `MergeTree` part that still stores the column under its old type while `ALTER TABLE ... MODIFY COLUMN` is pending:
-- with `apply_mutations_on_fly` and `apply_patch_parts` disabled the reader converts the whole column, but a direct read of
-- a subcolumn loses the conversion of the parent, so the subcolumn must not be pushed into the subquery.
-- https://github.com/ClickHouse/ClickHouse/issues/127322

SET enable_analyzer = 1;
SET apply_patch_parts = 0;
SET apply_mutations_on_fly = 0;

DROP TABLE IF EXISTS t_line;
CREATE TABLE t_line (id UInt64, p LineString, tup Tuple(a UInt32, b String)) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_line VALUES (1, [(0, 0), (1, 1), (2, 2)], (1, 'x'));
SYSTEM STOP MERGES t_line;
ALTER TABLE t_line MODIFY COLUMN p MultiLineString SETTINGS alter_sync = 0, mutations_sync = 0;

SELECT p.size0 FROM (SELECT p FROM t_line) SETTINGS optimize_push_subcolumns_into_subqueries = 0;
SELECT p.size0 FROM (SELECT p FROM t_line) SETTINGS optimize_push_subcolumns_into_subqueries = 1;

-- A column without a type change is still pushed down.
SELECT count() > 0 FROM (EXPLAIN QUERY TREE SELECT tup.a FROM (SELECT tup FROM t_line) SETTINGS optimize_push_subcolumns_into_subqueries = 1) WHERE explain LIKE '%column_name: tup.a,%';
SELECT tup.a FROM (SELECT tup FROM t_line) SETTINGS optimize_push_subcolumns_into_subqueries = 1;

SYSTEM START MERGES t_line;
DROP TABLE t_line;
