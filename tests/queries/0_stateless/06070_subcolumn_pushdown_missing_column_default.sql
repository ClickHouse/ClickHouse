-- A part that lacks a column added later fills it from the default expression separately for each read step.
-- With a nondeterministic default, the subcolumns of such a column must not be read in different steps.

DROP TABLE IF EXISTS t_subcolumn_pushdown_missing;
CREATE TABLE t_subcolumn_pushdown_missing (id UInt64) ENGINE = MergeTree ORDER BY id;
INSERT INTO t_subcolumn_pushdown_missing SELECT number FROM numbers(10000);
ALTER TABLE t_subcolumn_pushdown_missing ADD COLUMN tup Tuple(a UInt64, b UInt64) DEFAULT arrayMap(x -> tuple(x, x), [rand64()])[1];

SELECT countIf(tup.a != tup.b) FROM (SELECT tup FROM t_subcolumn_pushdown_missing) WHERE tup.a % 2 = 0;
WITH c AS (SELECT tup FROM t_subcolumn_pushdown_missing) SELECT countIf(tup.a != tup.b) FROM c WHERE tup.a % 2 = 0;
SELECT countIf(tup.a != tup.b) FROM (SELECT tup FROM (SELECT tup FROM t_subcolumn_pushdown_missing)) WHERE tup.a % 2 = 0;

DROP TABLE t_subcolumn_pushdown_missing;
