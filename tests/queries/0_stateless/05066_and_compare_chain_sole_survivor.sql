-- The `AND` comparison chain optimization prunes always-true comparisons. When one operand is left
-- it replaces the whole `AND`, so it must still evaluate that operand as a boolean.
SET optimize_redundant_comparisons = 1;
SET enable_analyzer = 1;

-- A non-boolean sole survivor has to be evaluated as a boolean, not returned verbatim.
SELECT materialize(2::UInt8) AND (materialize(7::UInt8) < 300);
SELECT materialize(2::UInt8)::LowCardinality(UInt8) AND (materialize(7::UInt8) < 300) SETTINGS allow_suspicious_low_cardinality_types = 1;
SELECT sum(reinterpret(materialize(2::UInt8), 'Bool') AND (materialize(7::UInt8) < 300));
SELECT materialize(256::UInt32) AND (materialize(7::UInt8) < 300);
SELECT materialize(true) AND (materialize(7::UInt8) < 300) AS v, toTypeName(v);
-- The comparison is pruned, and the `AND` is kept and given its identity operand, so the survivor is
-- booleanized without anything being wrapped around it.
SELECT count() > 0 FROM (EXPLAIN QUERY TREE run_passes = 1
SELECT materialize(2::UInt8) AND (materialize(7::UInt8) < 300)) WHERE explain ILIKE '%function_name: less%';
SELECT count() > 0 FROM (EXPLAIN QUERY TREE run_passes = 1
SELECT materialize(2::UInt8) AND (materialize(7::UInt8) < 300)) WHERE explain ILIKE '%function_name: and%';
SELECT count() > 0 FROM (EXPLAIN QUERY TREE run_passes = 1
SELECT materialize(2::UInt8) AND (materialize(7::UInt8) < 300)) WHERE explain ILIKE '%function_name: notEquals%';

-- A survivor that is already a boolean function stands in for the `AND` on its own.
SELECT (materialize(7::UInt8) = 7) AND (materialize(7::UInt8) < 300);
SELECT (materialize(7::UInt8) IN (7)) AND (materialize(7::UInt8) < 300);
SELECT isNull(materialize(7::UInt8)) AND (materialize(7::UInt8) < 300);
SELECT not(materialize(true)) AND (materialize(7::UInt8) < 300) AS v, toTypeName(v);
-- Such a survivor keeps the plan it has today: no `AND` is left around it, and the same probe
-- returns one when the optimization does not run, so its absence is what the first row asserts.
SELECT count() > 0 FROM (EXPLAIN QUERY TREE run_passes = 1
SELECT (materialize(7::UInt8) = 7) AND (materialize(7::UInt8) < 300)) WHERE explain ILIKE '%function_name: and%';
SELECT count() > 0 FROM (EXPLAIN QUERY TREE run_passes = 1
SELECT (materialize(7::UInt8) = 7) AND (materialize(7::UInt8) < 300)
SETTINGS optimize_redundant_comparisons = 0) WHERE explain ILIKE '%function_name: and%';

-- A `GROUP BY` key with such a chain, whose copies under `group_by_use_nulls` are `Nullable`.
SELECT c0 AND (u < 300) AS k, count() FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
GROUP BY c0 AND (u < 300) WITH ROLLUP ORDER BY k SETTINGS group_by_use_nulls = 1;

-- The same query with a comparison that is not always true, so nothing is pruned.
SELECT c0 AND (u < 5) AS k, count() FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
GROUP BY c0 AND (u < 5) WITH ROLLUP ORDER BY k SETTINGS group_by_use_nulls = 1;

SELECT c0 AND (u < 300) AS k, count() FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
GROUP BY c0 AND (u < 300) ORDER BY k SETTINGS group_by_use_nulls = 1;

-- A key whose surviving operand is a comparison.
SELECT (x = 3) AND (u < 300) AS k, count() FROM (SELECT 3::UInt8 AS x, 7::UInt8 AS u) t0
GROUP BY (x = 3) AND (u < 300) WITH ROLLUP ORDER BY k SETTINGS group_by_use_nulls = 1;

-- Copies of such a key also live outside the `GROUP BY` list: `grouping` keeps the key expression as
-- an argument, and an aggregate function over a key is replaced by a copy of the key.
SELECT grouping(c0 AND (u < 300)) AS g, count() FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
GROUP BY c0 AND (u < 300) WITH ROLLUP ORDER BY g SETTINGS group_by_use_nulls = 1;
SELECT grouping(c0 AND (u < 300)) AS g, count() FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
GROUP BY c0 AND (u < 300) WITH CUBE ORDER BY g SETTINGS group_by_use_nulls = 1;
SELECT grouping(c0 AND (u < 300)) AS g, count() FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
GROUP BY GROUPING SETS ((c0 AND (u < 300)), ()) ORDER BY g SETTINGS group_by_use_nulls = 1;
SELECT min(c0 AND (u < 300)) AS m, count() FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
GROUP BY GROUPING SETS ((c0 AND (u < 300)))
SETTINGS group_by_use_nulls = 1, optimize_aggregators_of_group_by_keys = 1;

-- A correlated reference to an operand of the key is rejected, as it is when nothing is pruned.
SELECT (SELECT c0) FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
GROUP BY c0 AND (u < 300) WITH ROLLUP SETTINGS group_by_use_nulls = 1; -- { serverError NOT_IMPLEMENTED }
SELECT (SELECT c0) FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
GROUP BY c0 AND (u < 300) WITH CUBE SETTINGS group_by_use_nulls = 1; -- { serverError NOT_IMPLEMENTED }
SELECT (SELECT c0) FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
GROUP BY GROUPING SETS ((c0 AND (u < 300)), ()) SETTINGS group_by_use_nulls = 1; -- { serverError NOT_IMPLEMENTED }
-- A copy of the key inside a nested query is not one of the `Nullable` copies, and reaches the same
-- rejection.
SELECT (SELECT c0 AND (u < 300)) FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
GROUP BY c0 AND (u < 300) WITH ROLLUP SETTINGS group_by_use_nulls = 1; -- { serverError NOT_IMPLEMENTED }
-- The same rejection where nothing is pruned, which is what the claim above is measured against.
SELECT (SELECT c0) FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
GROUP BY c0 AND (u < 5) WITH ROLLUP SETTINGS group_by_use_nulls = 1; -- { serverError NOT_IMPLEMENTED }

-- Chains in other clauses of such a query.
SELECT count() FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0 WHERE c0 AND (u < 300)
GROUP BY u WITH ROLLUP SETTINGS group_by_use_nulls = 1;
SELECT count() FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
JOIN (SELECT 1::Bool AS d0) t1 ON (t0.c0 = t1.d0) AND (t0.u < 300)
GROUP BY t0.u WITH ROLLUP SETTINGS group_by_use_nulls = 1;
-- An alias makes `WHERE k` and `GROUP BY k` the same node.
SELECT c0 AND (u < 300) AS k, count() FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
WHERE k GROUP BY k WITH ROLLUP ORDER BY k SETTINGS group_by_use_nulls = 1;
WITH (c0 AND (u < 300)) AS e
SELECT e, count() FROM (SELECT 1::Bool AS c0, 7::UInt8 AS u) t0
WHERE e GROUP BY e WITH ROLLUP ORDER BY e SETTINGS group_by_use_nulls = 1;

-- An `AND` typed `Nothing` is left as it is, because no value of that type can stand in for it.
SELECT count() FROM numbers(1) AS tx ARRAY JOIN [] AS a0 LEFT JOIN numbers(1) AS t2 ON a0 AND (materialize(7::UInt8) < 300);
SELECT count() FROM (SELECT count() FROM numbers(1) ARRAY JOIN [] AS a0 GROUP BY a0 AND (materialize(7::UInt8) < 300));
