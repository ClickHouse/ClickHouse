-- With `analyzer_alias_hides_table_name`, the type of an outer expression alias is learned by resolving it aside.
-- That resolution must type the other outer aliases it meets as the regular resolution does: the scalar `t` has no
-- `val`, so `t.val` inside the alias `u` keeps reading the table `t AS a`, and `u` has the type `Tuple(val UInt64)`.

SET enable_analyzer = 1;
SET analyzer_alias_hides_table_name = 1;

DROP TABLE IF EXISTS t;
DROP TABLE IF EXISTS u;
CREATE TABLE t (val UInt64) ENGINE = Memory;
INSERT INTO t VALUES (10), (20), (30);
CREATE TABLE u (val UInt64) ENGINE = Memory;
INSERT INTO u VALUES (10), (20), (30);

-- `u.val` reads the outer alias `u` = (2), so every row of `b` counts.
WITH materialize(1) AS t,
     CAST(tuple((SELECT count() FROM t AS a WHERE t.val > 15)), 'Tuple(val UInt64)') AS u
SELECT u, (SELECT count() FROM u AS b WHERE b.val > u.val);

-- The same with a constant scalar `t`.
WITH 1 AS t,
     CAST(tuple((SELECT count() FROM t AS a WHERE t.val > 15)), 'Tuple(val UInt64)') AS u
SELECT u, (SELECT count() FROM u AS b WHERE b.val > u.val);

-- The qualifier of a matcher: `u.*` expands the outer alias `u`.
WITH materialize(1) AS t,
     CAST(tuple((SELECT count() FROM t AS a WHERE t.val > 15)), 'Tuple(val UInt64)') AS u
SELECT u, (SELECT u.* FROM u AS b ORDER BY val LIMIT 1)
SETTINGS analyzer_compatibility_prefer_alias_over_subcolumn = 1;

-- An alias whose subquery refers to another such alias.
WITH materialize(1) AS t,
     CAST(tuple((SELECT count() FROM t AS a WHERE t.val > 15)), 'Tuple(val UInt64)') AS u,
     (SELECT count() FROM u AS c WHERE c.val > u.val) AS v
SELECT u, v;

DROP TABLE t;
DROP TABLE u;
