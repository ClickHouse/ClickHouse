-- Under `analyzer_alias_hides_table_name`, the probe that decides whether an enclosing query gives a qualifier a
-- reading combines the sides of a join the way the lookup does: when a side is a subquery, union or table function
-- without an alias (and `joined_subquery_requires_alias` is on), competing columns are ambiguous rather than resolved
-- by `single_join_prefer_left_table`, so an expression alias of the same name takes the identifier over with
-- `prefer_column_name_to_alias`. The nested matcher must then read that alias, whatever the order of the join.

SET analyzer_alias_hides_table_name = 1, prefer_column_name_to_alias = 1, analyzer_compatibility_prefer_alias_over_subcolumn = 1;

DROP TABLE IF EXISTS t;
CREATE TABLE t (val UInt64) ENGINE = Memory;
INSERT INTO t VALUES (10);

WITH (8,) AS t SELECT t, (SELECT t.* FROM t AS c LIMIT 1) FROM (SELECT 5 AS t) CROSS JOIN (SELECT tuple(7) AS t) AS b;
WITH (8,) AS t SELECT t, (SELECT t.* FROM t AS c LIMIT 1) FROM (SELECT tuple(7) AS t) AS b CROSS JOIN (SELECT 5 AS t);
WITH (8,) AS t SELECT t, (SELECT t.* FROM t AS c LIMIT 1) FROM (SELECT 5 AS t) INNER JOIN (SELECT tuple(7) AS t) AS b ON true;
WITH (8,) AS t SELECT t, (SELECT t.* FROM t AS c LIMIT 1) FROM (SELECT 5 AS t UNION ALL SELECT 6) CROSS JOIN (SELECT tuple(7) AS t) AS b ORDER BY ALL;
WITH (8,) AS t SELECT t, (SELECT t.* FROM t AS c LIMIT 1) FROM values('t UInt8', 5) CROSS JOIN (SELECT tuple(7) AS t) AS b;

DROP TABLE t;
